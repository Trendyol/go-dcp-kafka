package metadata

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
	jsoniter "github.com/json-iterator/go"
	"github.com/segmentio/kafka-go"
)

const defaultConnectMetadataTopic = "connect-offsets"

type connectMetadata struct {
	kafkaClient   gKafka.Client
	writer        topicMessageWriter
	readerFactory readerFactory
	topic         string
	groupName     string
	bucketName    string
	closeOnce     sync.Once
	closeErr      error
}

type keyElementData struct {
	Bucket    string `json:"bucket"`
	Partition string `json:"partition"`
}

type keyElement struct {
	DataVal  keyElementData
	StrVal   string
	IsString bool
}

func (k keyElement) MarshalJSON() ([]byte, error) {
	if k.IsString {
		return jsoniter.Marshal(k.StrVal)
	}
	return jsoniter.Marshal(k.DataVal)
}

func (k *keyElement) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil
	}

	switch trimmed[0] {
	case '"':
		k.IsString = true
		return jsoniter.Unmarshal(trimmed, &k.StrVal)
	case '{':
		k.IsString = false
		return jsoniter.Unmarshal(trimmed, &k.DataVal)
	default:
		return fmt.Errorf("unexpected JSON token for KeyElement: %s", string(trimmed[0]))
	}
}

type valueElement struct {
	VBUuid                 *uint64 `json:"vbuuid"`
	CollectionsManifestUid uint64  `json:"collectionsManifestUid"`
	SnapshotEndSeqNo       *uint64 `json:"snapshotEndSeqno"`
	BySeqNo                *uint64 `json:"bySeqno"`
	SnapshotStartSeqNo     *uint64 `json:"snapshotStartSeqno"`
}

func (el *valueElement) isValid() bool {
	return el != nil &&
		el.VBUuid != nil &&
		el.BySeqNo != nil &&
		el.SnapshotStartSeqNo != nil &&
		el.SnapshotEndSeqNo != nil
}

func uint64Ptr(v uint64) *uint64 {
	return &v
}

func derefUint64(p *uint64) uint64 {
	if p == nil {
		return 0
	}
	return *p
}

// SupportsDirtyOnlySave informs go-dcp that each vBucket is stored as an independent Connect offset key.
func (s *connectMetadata) SupportsDirtyOnlySave() bool {
	return true
}

func (s *connectMetadata) Close() error {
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

func (s *connectMetadata) marshalKey(vbID uint16) ([]byte, error) {
	return jsoniter.Marshal([]keyElement{
		{
			IsString: true,
			StrVal:   s.groupName,
		},
		{
			DataVal: keyElementData{
				Bucket:    s.bucketName,
				Partition: strconv.Itoa(int(vbID)),
			},
		},
	})
}

func (s *connectMetadata) Save(state map[uint16]*models.CheckpointDocument, dirtyOffsets map[uint16]bool, bucketUUID string) error {
	return s.SaveContext(context.Background(), state, dirtyOffsets, bucketUUID)
}

func (s *connectMetadata) SaveContext(
	ctx context.Context,
	state map[uint16]*models.CheckpointDocument,
	dirtyOffsets map[uint16]bool,
	_ string,
) error {
	if s.writer == nil {
		return errors.New("connect metadata writer is nil")
	}

	messages := make([]kafka.Message, 0, len(dirtyOffsets))
	for vbID, document := range state {
		if !dirtyOffsets[vbID] || document == nil || document.Checkpoint == nil {
			continue
		}

		var snapStart, snapEnd uint64
		if document.Checkpoint.Snapshot != nil {
			snapStart = document.Checkpoint.Snapshot.StartSeqNo
			snapEnd = document.Checkpoint.Snapshot.EndSeqNo
		}

		value, err := jsoniter.Marshal(&valueElement{
			VBUuid:                 uint64Ptr(document.Checkpoint.VbUUID),
			CollectionsManifestUid: 1,
			SnapshotEndSeqNo:       uint64Ptr(snapEnd),
			BySeqNo:                uint64Ptr(document.Checkpoint.SeqNo),
			SnapshotStartSeqNo:     uint64Ptr(snapStart),
		})
		if err != nil {
			return err
		}

		key, err := s.marshalKey(vbID)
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

func (s *connectMetadata) SaveResetContext(
	ctx context.Context,
	state map[uint16]*models.CheckpointDocument,
	dirtyOffsets map[uint16]bool,
	bucketUUID string,
) error {
	return s.SaveContext(ctx, state, dirtyOffsets, bucketUUID)
}

func (s *connectMetadata) parseConnectKey(raw []byte) (uint16, bool) {
	var key []keyElement
	if err := jsoniter.Unmarshal(raw, &key); err != nil {
		logger.Log.Debug("ignoring non-couchbase connect metadata key", "error", err)
		return 0, false
	}
	if len(key) == 0 || len(key)%2 != 0 {
		logger.Log.Warn("connect metadata key does not have a non-empty even number of elements", "len", len(key))
		return 0, false
	}

	for i := 0; i < len(key); i += 2 {
		if !key[i].IsString {
			logger.Log.Warn("connect metadata key index need to be string", "index", i)
			continue
		}
		if key[i+1].IsString {
			logger.Log.Warn("connect metadata key index does not need to be string", "index", i+1)
			continue
		}
		if key[i].StrVal != s.groupName || key[i+1].DataVal.Bucket != s.bucketName {
			continue
		}

		vbID64, err := strconv.ParseUint(key[i+1].DataVal.Partition, 10, 16)
		if err != nil {
			logger.Log.Warn("connect metadata key partition parse error", "partition", key[i+1].DataVal.Partition, "error", err)
			return 0, false
		}
		return uint16(vbID64), true
	}

	return 0, false
}

func (s *connectMetadata) Load(
	vbIDs []uint16,
	bucketUUID string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	return s.LoadContext(context.Background(), vbIDs, bucketUUID)
}

func (s *connectMetadata) LoadContext(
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
		vbID, matched := s.parseConnectKey(m.Key)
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

		var value *valueElement
		if uErr := jsoniter.Unmarshal(m.Value, &value); uErr != nil || !value.isValid() {
			logger.Log.Warn("connect metadata value unmarshal error", "vbID", vbID, "error", uErr)
			recordCheckpointEntry(loaded, vbID, m, newCorruptedCheckpoint(bucketUUID), false)
			return
		}
		recordCheckpointEntry(loaded, vbID, m, NewCheckpointDocumentFromValueElement(value, bucketUUID), false)
	})
	if err != nil {
		return nil, false, err
	}

	state, exist := buildLoadedState(vbIDs, bucketUUID, loaded)
	return state, exist, nil
}

func (s *connectMetadata) Clear(vbIDs []uint16) error {
	return s.ClearContext(context.Background(), vbIDs)
}

func (s *connectMetadata) ClearContext(ctx context.Context, vbIDs []uint16) error {
	if len(vbIDs) == 0 {
		return nil
	}
	if s.writer == nil {
		return errors.New("connect metadata writer is nil")
	}

	messages := make([]kafka.Message, 0, len(vbIDs))
	for _, vbID := range vbIDs {
		key, err := s.marshalKey(vbID)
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

func NewCheckpointDocumentFromValueElement(el *valueElement, bucketUUID string) *models.CheckpointDocument {
	if el == nil {
		return models.NewEmptyCheckpointDocument(bucketUUID)
	}
	return &models.CheckpointDocument{
		Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID: derefUint64(el.VBUuid),
			SeqNo:  derefUint64(el.BySeqNo),
			Snapshot: &models.CheckpointDocumentSnapshot{
				StartSeqNo: derefUint64(el.SnapshotStartSeqNo),
				EndSeqNo:   derefUint64(el.SnapshotEndSeqNo),
			},
		},
		BucketUUID: bucketUUID,
	}
}

// NewConnectMetadataWithConfig initializes a Kafka Connect offset metadata store
// with an optional metadata.config["topic"] override (defaults to "connect-offsets").
func NewConnectMetadataWithConfig(
	kafkaClient gKafka.Client,
	metadataConfig map[string]string,
	groupName string,
	bucketName string,
) (metadata.Metadata, error) {
	if kafkaClient == nil {
		return nil, errors.New("kafka client cannot be nil")
	}
	if strings.TrimSpace(groupName) == "" {
		return nil, errors.New("groupName cannot be empty")
	}
	if strings.TrimSpace(bucketName) == "" {
		return nil, errors.New("bucketName cannot be empty")
	}
	topic := defaultConnectMetadataTopic
	if rawTopic, ok := metadataConfig["topic"]; ok {
		trimmed := strings.TrimSpace(rawTopic)
		if trimmed == "" {
			return nil, errors.New("connect metadata topic cannot be empty")
		}
		topic = trimmed
	}
	if err := kafkaClient.CheckTopicIsCompacted(topic); err != nil {
		return nil, err
	}
	return &connectMetadata{
		kafkaClient: kafkaClient,
		writer:      newKeyAffineWriter(kafkaClient, kafka.Murmur2Balancer{}),
		topic:       topic,
		groupName:   groupName,
		bucketName:  bucketName,
	}, nil
}

func NewConnectMetadata(
	kafkaClient gKafka.Client,
	groupName string,
	bucketName string,
) metadata.Metadata {
	md, err := NewConnectMetadataWithConfig(kafkaClient, nil, groupName, bucketName)
	if err != nil {
		logger.Log.Error("error while connect metadata", "error", err)
		panic(err)
	}
	return md
}
