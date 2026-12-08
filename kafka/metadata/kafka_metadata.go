package metadata

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"

	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
	jsoniter "github.com/json-iterator/go"
	"github.com/segmentio/kafka-go"
)

const (
	defaultKafkaMetadataPartitions        = 25
	defaultKafkaMetadataReplicationFactor = 3
)

type kafkaMetadata struct {
	kafkaClient   gKafka.Client
	writer        topicMessageWriter
	readerFactory readerFactory
	topic         string
	groupName     string
	closeOnce     sync.Once
	closeErr      error
}

// SupportsDirtyOnlySave informs go-dcp that each vBucket is stored as an independent Kafka key.
func (s *kafkaMetadata) SupportsDirtyOnlySave() bool {
	return true
}

func (s *kafkaMetadata) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		if s.writer != nil {
			s.closeErr = s.writer.Close()
		}
	})
	return s.closeErr
}

func (s *kafkaMetadata) Save(state map[uint16]*models.CheckpointDocument, dirtyOffsets map[uint16]bool, bucketUUID string) error {
	return s.SaveContext(context.Background(), state, dirtyOffsets, bucketUUID)
}

func (s *kafkaMetadata) SaveContext(
	ctx context.Context,
	state map[uint16]*models.CheckpointDocument,
	dirtyOffsets map[uint16]bool,
	_ string,
) error {
	if s.writer == nil {
		return errors.New("kafka metadata writer is nil")
	}

	messages := make([]kafka.Message, 0, len(dirtyOffsets))
	for vbID, document := range state {
		if !dirtyOffsets[vbID] || document == nil {
			continue
		}

		key, err := formatCheckpointID(vbID, s.groupName)
		if err != nil {
			return err
		}

		value, err := jsoniter.Marshal(document)
		if err != nil {
			return err
		}

		messages = append(messages, kafka.Message{
			Topic: s.topic,
			Key:   key,
			Value: value,
		})
	}

	if len(messages) == 0 {
		return nil
	}

	writeCtx, cancel := withDefaultTimeout(ctx, defaultMetadataWriteTimeout)
	defer cancel()
	return s.writer.WriteMessages(writeCtx, messages...)
}

func (s *kafkaMetadata) SaveResetContext(
	ctx context.Context,
	state map[uint16]*models.CheckpointDocument,
	dirtyOffsets map[uint16]bool,
	bucketUUID string,
) error {
	return s.SaveContext(ctx, state, dirtyOffsets, bucketUUID)
}

func (s *kafkaMetadata) Load(
	vbIDs []uint16,
	bucketUUID string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	return s.LoadContext(context.Background(), vbIDs, bucketUUID)
}

func (s *kafkaMetadata) LoadContext(
	ctx context.Context,
	vbIDs []uint16,
	bucketUUID string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	if len(vbIDs) == 0 {
		state, exist := buildLoadedState(nil, bucketUUID, nil)
		return state, exist, nil
	}
	requested := buildRequestedSet(vbIDs)
	loaded := make(map[uint16]loadedCheckpointEntry, len(requested))

	err := readTopicMessages(ctx, s.kafkaClient, s.readerFactory, s.topic, func(m kafka.Message) {
		vbID, matched := parseCheckpointVbID(string(m.Key), s.groupName)
		if !matched {
			return
		}
		if _, want := requested[vbID]; !want {
			return
		}
		if len(m.Value) == 0 {
			recordCheckpointEntry(loaded, vbID, m, nil, true)
			return
		}

		var doc *models.CheckpointDocument
		if uErr := jsoniter.Unmarshal(m.Value, &doc); uErr != nil ||
			doc == nil || doc.Checkpoint == nil || doc.Checkpoint.Snapshot == nil {
			logger.Log.Warn("kafka metadata checkpoint unmarshal error", "vbID", vbID, "error", uErr)
			recordCheckpointEntry(loaded, vbID, m, newCorruptedCheckpoint(bucketUUID), false)
			return
		}
		recordCheckpointEntry(loaded, vbID, m, doc, false)
	})
	if err != nil {
		return nil, false, err
	}

	state, exist := buildLoadedState(vbIDs, bucketUUID, loaded)
	return state, exist, nil
}

func (s *kafkaMetadata) Clear(vbIDs []uint16) error {
	return s.ClearContext(context.Background(), vbIDs)
}

func (s *kafkaMetadata) ClearContext(ctx context.Context, vbIDs []uint16) error {
	if len(vbIDs) == 0 {
		return nil
	}
	if s.writer == nil {
		return errors.New("kafka metadata writer is nil")
	}

	messages := make([]kafka.Message, 0, len(vbIDs))
	for _, vbID := range vbIDs {
		key, err := formatCheckpointID(vbID, s.groupName)
		if err != nil {
			return err
		}
		messages = append(messages, kafka.Message{
			Topic: s.topic,
			Key:   key,
			Value: nil,
		})
	}

	writeCtx, cancel := withDefaultTimeout(ctx, defaultMetadataWriteTimeout)
	defer cancel()
	return s.writer.WriteMessages(writeCtx, messages...)
}

func parsePositiveIntConfig(cfg map[string]string, key string, defaultVal int) (int, error) {
	raw, ok := cfg[key]
	if !ok {
		return defaultVal, nil
	}
	val, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", key, raw, err)
	}
	if val <= 0 {
		return 0, fmt.Errorf("%s must be positive (got %d)", key, val)
	}
	return val, nil
}

// NewKafkaMetadataWithOptions initializes a compacted-topic Kafka checkpoint store.
// It checks whether the topic already exists and is compacted before attempting creation
// so clusters without CreateTopics ACLs work on restart, and skips topic creation
// entirely when readOnly is true.
func NewKafkaMetadataWithOptions(
	kafkaClient gKafka.Client,
	kafkaMetadataConfig map[string]string,
	groupName string,
	readOnly bool,
) (metadata.Metadata, error) {
	if kafkaClient == nil {
		return nil, errors.New("kafka client cannot be nil")
	}
	if strings.TrimSpace(groupName) == "" {
		return nil, errors.New("groupName cannot be empty")
	}
	if strings.Contains(groupName, ".") {
		return nil, errors.New("unsupported group name includes dot")
	}

	rawTopic, ok := kafkaMetadataConfig["topic"]
	if !ok {
		return nil, errors.New("topic is not defined")
	}
	topic := strings.TrimSpace(rawTopic)
	if topic == "" {
		return nil, errors.New("topic is empty")
	}

	partition, err := parsePositiveIntConfig(kafkaMetadataConfig, "partition", defaultKafkaMetadataPartitions)
	if err != nil {
		return nil, err
	}
	if partition > math.MaxInt32 {
		return nil, fmt.Errorf("partition must be <= %d (got %d)", math.MaxInt32, partition)
	}

	replicationFactor, err := parsePositiveIntConfig(
		kafkaMetadataConfig,
		"replicationFactor",
		defaultKafkaMetadataReplicationFactor,
	)
	if err != nil {
		return nil, err
	}
	if replicationFactor > math.MaxInt16 {
		return nil, fmt.Errorf("replicationFactor must be <= %d (got %d)", math.MaxInt16, replicationFactor)
	}

	if err = ensureCompactedMetadataTopic(kafkaClient, topic, partition, replicationFactor, readOnly); err != nil {
		return nil, err
	}

	return &kafkaMetadata{
		kafkaClient: kafkaClient,
		writer:      newKeyAffineWriter(kafkaClient, &kafka.Hash{}),
		topic:       topic,
		groupName:   groupName,
	}, nil
}

func ensureCompactedMetadataTopic(
	kafkaClient gKafka.Client,
	topic string,
	partition int,
	replicationFactor int,
	readOnly bool,
) error {
	err := kafkaClient.CheckTopicIsCompacted(topic)
	if err == nil {
		return nil
	}
	if !errors.Is(err, kafka.UnknownTopicOrPartition) || readOnly {
		return err
	}
	if createErr := kafkaClient.CreateCompactedTopic(topic, partition, replicationFactor); createErr != nil &&
		!errors.Is(createErr, kafka.TopicAlreadyExists) {
		return createErr
	}
	return kafkaClient.CheckTopicIsCompacted(topic)
}

// NewKafkaMetadataWithError initializes a compacted-topic Kafka checkpoint store
// and returns any validation or topic setup error instead of panicking.
func NewKafkaMetadataWithError(
	kafkaClient gKafka.Client,
	kafkaMetadataConfig map[string]string,
	groupName string,
) (metadata.Metadata, error) {
	return NewKafkaMetadataWithOptions(kafkaClient, kafkaMetadataConfig, groupName, false)
}

func NewKafkaMetadata(
	kafkaClient gKafka.Client,
	kafkaMetadataConfig map[string]string,
	groupName string,
) metadata.Metadata {
	md, err := NewKafkaMetadataWithError(kafkaClient, kafkaMetadataConfig, groupName)
	if err != nil {
		logger.Log.Error("error while kafka metadata", "error", err)
		panic(err)
	}
	return md
}

func formatCheckpointID(vbID uint16, groupName string) ([]byte, error) {
	if strings.Contains(groupName, ".") {
		return nil, errors.New("unsupported group name includes dot")
	}
	return []byte(helpers.Prefix + groupName + ":checkpoint:" + strconv.Itoa(int(vbID))), nil
}

func parseCheckpointVbID(checkpointID string, groupName string) (uint16, bool) {
	prefix := helpers.Prefix + groupName + ":checkpoint:"
	vbStr, ok := strings.CutPrefix(checkpointID, prefix)
	if !ok || vbStr == "" {
		return 0, false
	}
	vbID, err := strconv.ParseUint(vbStr, 10, 16)
	if err != nil {
		logger.Log.Warn("ignoring invalid kafka checkpoint key", "key", checkpointID, "error", err)
		return 0, false
	}
	return uint16(vbID), true
}
