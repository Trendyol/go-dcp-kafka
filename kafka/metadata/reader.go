package metadata

import (
	"context"
	"fmt"
	"sync"
	"time"

	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/segmentio/kafka-go"
)

const (
	defaultMetadataWriteTimeout = 30 * time.Second
	defaultMetadataLoadTimeout  = 60 * time.Second
	metadataReadChannelBuffer   = 256
)

type topicMessageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type topicMessageReader interface {
	ReadMessage(ctx context.Context) (kafka.Message, error)
	Close() error
}

type readerFactory func(topic string, partition int, startOffset int64) topicMessageReader

type partitionFetcher interface {
	FetchPartitionMessages(
		ctx context.Context,
		topic string,
		partition int,
		startOffset int64,
		lastOffset int64,
		emit func(kafka.Message) bool,
	) error
}

type loadedCheckpointEntry struct {
	doc       *models.CheckpointDocument
	timestamp time.Time
	offset    int64
	partition int
	tombstone bool
}

func newKeyAffineWriter(kafkaClient gKafka.Client, balancer kafka.Balancer) topicMessageWriter {
	w := kafkaClient.Producer(nil)
	if w == nil {
		return nil
	}
	// Compacted checkpoint topics always pin a deterministic key-affine balancer
	// independent of data-plane kafka.balancer, forbid implicit topic auto-creation,
	// and require ISR durability so updates and tombstones stay consistent.
	if balancer == nil {
		balancer = &kafka.Hash{}
	}
	w.Balancer = balancer
	w.AllowAutoTopicCreation = false
	w.RequiredAcks = kafka.RequireAll
	return w
}

func buildRequestedSet(vbIDs []uint16) map[uint16]struct{} {
	req := make(map[uint16]struct{}, len(vbIDs))
	for _, vbID := range vbIDs {
		req[vbID] = struct{}{}
	}
	return req
}

func shouldReplaceEntry(prev loadedCheckpointEntry, m kafka.Message) bool {
	if m.Partition == prev.partition {
		return m.Offset >= prev.offset
	}
	if !m.Time.Equal(prev.timestamp) {
		return m.Time.After(prev.timestamp)
	}
	return m.Partition > prev.partition
}

func recordCheckpointEntry(
	loaded map[uint16]loadedCheckpointEntry,
	vbID uint16,
	m kafka.Message,
	doc *models.CheckpointDocument,
	tombstone bool,
) {
	if prev, exists := loaded[vbID]; exists && !shouldReplaceEntry(prev, m) {
		return
	}
	loaded[vbID] = loadedCheckpointEntry{
		doc:       doc,
		timestamp: m.Time,
		offset:    m.Offset,
		partition: m.Partition,
		tombstone: tombstone,
	}
}

func buildLoadedState(
	vbIDs []uint16,
	bucketUUID string,
	loaded map[uint16]loadedCheckpointEntry,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool) {
	capacity := max(len(vbIDs), 16)
	state := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](uint64(capacity))
	exist := false
	for _, vbID := range vbIDs {
		if entry, ok := loaded[vbID]; ok && !entry.tombstone && entry.doc != nil {
			state.Store(vbID, entry.doc)
			if !entry.doc.Corrupted {
				exist = true
			}
			continue
		}
		state.Store(vbID, models.NewEmptyCheckpointDocument(bucketUUID))
	}
	return state, exist
}

func newCorruptedCheckpoint(bucketUUID string) *models.CheckpointDocument {
	doc := models.NewEmptyCheckpointDocument(bucketUUID)
	doc.Corrupted = true
	return doc
}

func withDefaultTimeout(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	if _, hasDeadline := parent.Deadline(); hasDeadline {
		return parent, func() {}
	}
	return context.WithTimeout(parent, timeout)
}

func getPartitionsWithContext(ctx context.Context, kafkaClient gKafka.Client, topic string) ([]int, error) {
	if ctxClient, ok := kafkaClient.(gKafka.ContextClient); ok {
		return ctxClient.GetPartitionsContext(ctx, topic)
	}
	return kafkaClient.GetPartitions(topic)
}

func getEndOffsetsWithContext(
	ctx context.Context,
	kafkaClient gKafka.Client,
	topic string,
	partitions []int,
) ([]kafka.PartitionOffsets, error) {
	if ctxClient, ok := kafkaClient.(gKafka.ContextClient); ok {
		return ctxClient.GetEndOffsetsContext(ctx, topic, partitions)
	}
	return kafkaClient.GetEndOffsets(topic, partitions)
}

func resolvePartitionStartOffset(endOffset kafka.PartitionOffsets) (int64, bool) {
	// Skip empty or fully compacted/deleted partitions before creating a Reader.
	if endOffset.LastOffset <= 0 {
		return 0, false
	}
	if endOffset.FirstOffset >= 0 && endOffset.FirstOffset >= endOffset.LastOffset {
		return 0, false
	}
	// Always start from kafka.FirstOffset so concurrent log compaction between
	// GetEndOffsetsContext and ReadMessage does not trigger OffsetOutOfRange retries.
	return kafka.FirstOffset, true
}

func readPartitionMessages(
	ctx context.Context,
	r topicMessageReader,
	topic string,
	partition int,
	lastOffset int64,
	ch chan<- kafka.Message,
	recordErr func(error),
) {
	defer func() {
		if closeErr := r.Close(); closeErr != nil {
			logger.Log.Error("failed to close metadata consumer", "topic", topic, "partition", partition, "error", closeErr)
		}
	}()

	for {
		m, rErr := r.ReadMessage(ctx)
		if rErr != nil {
			recordErr(fmt.Errorf("read metadata topic=%s partition=%d: %w", topic, partition, rErr))
			return
		}
		select {
		case ch <- m:
		case <-ctx.Done():
			return
		}
		if m.Offset+1 >= lastOffset {
			return
		}
	}
}

func fetchPartitionMessages(
	ctx context.Context,
	fetcher partitionFetcher,
	topic string,
	partition int,
	startOffset int64,
	lastOffset int64,
	ch chan<- kafka.Message,
	recordErr func(error),
) {
	fErr := fetcher.FetchPartitionMessages(ctx, topic, partition, startOffset, lastOffset, func(m kafka.Message) bool {
		select {
		case ch <- m:
		case <-ctx.Done():
			return false
		}
		return m.Offset+1 < lastOffset
	})
	if fErr != nil && ctx.Err() == nil {
		recordErr(fmt.Errorf("read metadata topic=%s partition=%d: %w", topic, partition, fErr))
	}
}

func readTopicMessages(
	ctx context.Context,
	kafkaClient gKafka.Client,
	customReader readerFactory,
	topic string,
	handle func(kafka.Message),
) error {
	loadCtx, cancelTimeout := withDefaultTimeout(ctx, defaultMetadataLoadTimeout)
	defer cancelTimeout()

	partitions, err := getPartitionsWithContext(loadCtx, kafkaClient, topic)
	if err != nil || len(partitions) == 0 {
		return err
	}
	endOffsets, err := getEndOffsetsWithContext(loadCtx, kafkaClient, topic, partitions)
	if err != nil {
		return err
	}

	readCtx, cancelRead := context.WithCancel(loadCtx)
	defer cancelRead()

	ch := make(chan kafka.Message, metadataReadChannelBuffer)
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	recordErr := func(rErr error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = rErr
			cancelRead()
		}
		errMu.Unlock()
	}

	fetcher, hasFetcher := kafkaClient.(partitionFetcher)
	useFetcher := customReader == nil && hasFetcher

	for _, endOffset := range endOffsets {
		if endOffset.Error != nil {
			cancelRead()
			wg.Wait()
			return fmt.Errorf("topic=%s partition=%d: %w", topic, endOffset.Partition, endOffset.Error)
		}
		startOffset, nonEmpty := resolvePartitionStartOffset(endOffset)
		if !nonEmpty {
			continue
		}
		if useFetcher {
			wg.Add(1)
			go func(part int, start, last int64) {
				defer wg.Done()
				fetchPartitionMessages(readCtx, fetcher, topic, part, start, last, ch, recordErr)
			}(endOffset.Partition, startOffset, endOffset.LastOffset)
			continue
		}
		var reader topicMessageReader
		if customReader != nil {
			reader = customReader(topic, endOffset.Partition, startOffset)
		} else {
			reader = kafkaClient.Consumer(topic, endOffset.Partition, startOffset)
		}
		wg.Add(1)
		go func(r topicMessageReader, part int, last int64) {
			defer wg.Done()
			readPartitionMessages(readCtx, r, topic, part, last, ch, recordErr)
		}(reader, endOffset.Partition, endOffset.LastOffset)
	}

	go func() {
		wg.Wait()
		close(ch)
	}()

	for m := range ch {
		handle(m)
	}

	errMu.Lock()
	err = firstErr
	errMu.Unlock()
	if err != nil {
		return err
	}
	return loadCtx.Err()
}
