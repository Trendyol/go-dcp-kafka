package metadata

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"

	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/wrapper"

	"github.com/Trendyol/go-dcp/models"

	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/json-iterator/go"
	"github.com/segmentio/kafka-go"
)

type kafkaMetadata struct {
	kafkaClient gKafka.Client
	writer      *kafka.Writer
	topic       string
	groupName   string
}

func (s *kafkaMetadata) Save(state map[uint16]*models.CheckpointDocument, dirtyOffsets map[uint16]bool, _ string) error {
	messages := make([]kafka.Message, 0, len(state))
	for vbID, document := range state {
		if !dirtyOffsets[vbID] {
			continue
		}

		value, err := jsoniter.Marshal(document)
		if err != nil {
			return err
		}

		messages = append(messages, kafka.Message{
			Topic: s.topic,
			Key:   getCheckpointID(vbID, s.groupName),
			Value: value,
		})
	}

	return s.writer.WriteMessages(context.Background(), messages...)
}

func (s *kafkaMetadata) Load( //nolint:funlen
	vbIDs []uint16,
	bucketUUID string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	partitions, err := s.kafkaClient.GetPartitions(s.topic)
	if err != nil {
		return nil, false, err
	}

	endOffsets, err := s.kafkaClient.GetEndOffsets(s.topic, partitions)
	if err != nil {
		return nil, false, err
	}

	ch := make(chan kafka.Message)
	wg := &sync.WaitGroup{}
	wg.Add(len(endOffsets))

	for _, endOffset := range endOffsets {
		consumer := s.kafkaClient.Consumer(s.topic, endOffset.Partition, endOffset.FirstOffset)

		if endOffset.FirstOffset == -1 && endOffset.LastOffset == 0 {
			wg.Done()
			continue
		}

		go func(consumer *kafka.Reader, lastOffset int64) {
			for {
				m, err := consumer.ReadMessage(context.Background())
				if err != nil {
					break
				}

				ch <- m
				if m.Offset+1 >= lastOffset {
					break
				}
			}

			if err := consumer.Close(); err != nil {
				logger.Log.Error("failed to close consumer", "error", err)
			}

			wg.Done()
		}(consumer, endOffset.LastOffset)
	}

	state := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](1024)
	exist := false

	go func() {
		for m := range ch {
			var doc *models.CheckpointDocument

			err = jsoniter.Unmarshal(m.Value, &doc)
			if err != nil {
				doc = models.NewEmptyCheckpointDocument(bucketUUID)
			} else {
				exist = true
			}

			vbID := getVbIdFromCheckpointId(string(m.Key))
			state.Store(vbID, doc)
		}
	}()

	wg.Wait()

	for _, vbID := range vbIDs {
		_, ok := state.Load(vbID)
		if !ok {
			state.Store(vbID, models.NewEmptyCheckpointDocument(bucketUUID))
		}
	}

	return state, exist, nil
}

func (s *kafkaMetadata) Clear(_ []uint16) error {
	return nil
}

func NewKafkaMetadata(
	kafkaClient gKafka.Client,
	kafkaMetadataConfig map[string]string,
	groupName string,
) metadata.Metadata {
	var topic string
	var partition int
	var replicationFactor int

	if _, ok := kafkaMetadataConfig["topic"]; ok {
		topic = kafkaMetadataConfig["topic"]
	} else {
		err := errors.New("topic is not defined")
		logger.Log.Error("error while kafka metadata", "error", err)
		panic(err)
	}

	if topic == "" {
		err := errors.New("topic is empty")
		logger.Log.Error("error while kafka metadata", "error", err)
		panic(err)
	}

	if _, ok := kafkaMetadataConfig["partition"]; ok {
		partition, _ = strconv.Atoi(kafkaMetadataConfig["partition"])
	} else {
		partition = 25
	}

	if partition == 0 {
		err := errors.New("partition is 0")
		logger.Log.Error("error while kafka metadata", "error", err)
		panic(err)
	}

	if _, ok := kafkaMetadataConfig["replicationFactor"]; ok {
		replicationFactor, _ = strconv.Atoi(kafkaMetadataConfig["replicationFactor"])
	} else {
		replicationFactor = 3
	}

	if replicationFactor == 0 {
		err := errors.New("replicationFactor is 0")
		logger.Log.Error("error while kafka metadata", "error", err)
		panic(err)
	}

	metadata := &kafkaMetadata{
		kafkaClient: kafkaClient,
		writer:      kafkaClient.Producer(nil),
		topic:       topic,
		groupName:   groupName,
	}

	err := kafkaClient.CreateCompactedTopic(topic, partition, replicationFactor)

	if err != nil && !errors.Is(err, kafka.TopicAlreadyExists) {
		logger.Log.Error("error while kafka metadata", "error", err)
		panic(err)
	}

	err = kafkaClient.CheckTopicIsCompacted(metadata.topic)
	if err != nil {
		logger.Log.Error("error while kafka metadata", "error", err)
		panic(err)
	}

	return metadata
}

func getCheckpointID(vbID uint16, groupName string) []byte {
	// _connector:cbgo:groupName:stdout-listener:checkpoint:vbId
	if strings.Contains(groupName, ".") {
		err := errors.New("unsupported group name includes dot")
		logger.Log.Error("error while get checkpoint id", "error", err)
		panic(err)
	}
	return []byte(helpers.Prefix + groupName + ":checkpoint:" + strconv.Itoa(int(vbID)))
}

func getVbIdFromCheckpointId(checkpointId string) uint16 {
	parts := strings.Split(checkpointId, ":")
	if len(parts) != 6 {
		err := errors.New("invalid checkpoint id")
		logger.Log.Error("error while get checkpoint id", "error", err)
		panic(err)
	}

	vbId, err := strconv.ParseUint(parts[5], 10, 16)
	if err != nil {
		logger.Log.Error("error while get checkpoint id", "error", err)
		panic(err)
	}

	return uint16(vbId)
}
