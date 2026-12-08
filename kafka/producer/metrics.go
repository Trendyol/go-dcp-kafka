package producer

import (
	"context"
	"errors"
	"math"
	"net"
	"os"
	"sort"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	overflowTopicLabel      = "__other__"
	maxTrackedTopicLabels   = 1000
	latencyHistogramBuckets = 14
)

type flushReason uint8

const (
	flushReasonSize flushReason = iota
	flushReasonBytes
	flushReasonBatchEnd
	flushReasonTicker
	flushReasonShutdown
)

type rejectionMetricsProvider interface {
	SnapshotRejectionMetrics() (success, errCount, truncated uint64)
}

type topicStat struct {
	count int64
	bytes int64
}

var (
	latencyBucketBoundsSec = [latencyHistogramBuckets]float64{
		0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
	}

	latencyBucketBoundsNs = [latencyHistogramBuckets]int64{
		int64(1 * time.Millisecond),
		int64(5 * time.Millisecond),
		int64(10 * time.Millisecond),
		int64(25 * time.Millisecond),
		int64(50 * time.Millisecond),
		int64(100 * time.Millisecond),
		int64(250 * time.Millisecond),
		int64(500 * time.Millisecond),
		int64(1 * time.Second),
		int64(2500 * time.Millisecond),
		int64(5 * time.Second),
		int64(10 * time.Second),
		int64(30 * time.Second),
		int64(60 * time.Second),
	}
)

// HistogramSnapshot holds an immutable Prometheus-compatible cumulative histogram snapshot.
type HistogramSnapshot struct {
	Buckets map[float64]uint64
	Count   uint64
	Sum     float64
}

// TopicMessageMetricCount is a single snapshot entry for message count and byte counters.
type TopicMessageMetricCount struct {
	Result string
	Topic  string
	Count  int64
	Bytes  int64
}

// MetricSnapshot is a thread-safe copy of producer metrics suitable for Prometheus scraping.
type MetricSnapshot struct {
	ProcessLatencyHistogram      HistogramSnapshot
	BatchProduceLatencyHistogram HistogramSnapshot
	MapperDurationHistogram      HistogramSnapshot
	CheckpointCommitHistogram    HistogramSnapshot
	Messages                     []TopicMessageMetricCount
	KafkaConnectorLatencyMs      int64
	BatchProduceLatencyMs        int64
	BatchSize                    int64
	BatchByteSize                int64
	BatchInFlight                int64
	PipelinePendingAcks          int64
	WriterPoolSize               int64
	LastProduceTimestampSec      float64
	BatchRequestSuccessTotal     uint64
	BatchRequestErrorTotal       uint64
	BatchSplitTotal              uint64
	BatchFlushSizeTotal          uint64
	BatchFlushBytesTotal         uint64
	BatchFlushBatchEndTotal      uint64
	BatchFlushTickerTotal        uint64
	BatchFlushShutdownTotal      uint64
	ErrorMessageTooLargeTotal    uint64
	ErrorTimeoutTotal            uint64
	ErrorAuthorizationTotal      uint64
	ErrorLeaderNotAvailableTotal uint64
	ErrorCanceledTotal           uint64
	ErrorOtherTotal              uint64
	DCPEventMutationTotal        uint64
	DCPEventDeletionTotal        uint64
	DCPEventExpirationTotal      uint64
	EventSkippedTotal            uint64
	PipelineSlotWaitTotal        uint64
	PipelineKeyConflictWaitTotal uint64
	CheckpointCommitTotal        uint64
	RejectionLogSuccessTotal     uint64
	RejectionLogErrorTotal       uint64
	RejectionLogTruncatedTotal   uint64
}

type latencyHistogram struct {
	buckets    [latencyHistogramBuckets + 1]atomic.Uint64
	sumSecBits atomic.Uint64
}

func atomicAddFloat64(bits *atomic.Uint64, delta float64) {
	if delta == 0 {
		return
	}
	for {
		oldBits := bits.Load()
		newBits := math.Float64bits(math.Float64frombits(oldBits) + delta)
		if bits.CompareAndSwap(oldBits, newBits) {
			return
		}
	}
}

func (h *latencyHistogram) observe(d time.Duration) {
	ns := max(d.Nanoseconds(), 0)
	idx := latencyHistogramBuckets
	for i := range latencyHistogramBuckets {
		if ns <= latencyBucketBoundsNs[i] {
			idx = i
			break
		}
	}
	h.buckets[idx].Add(1)
	atomicAddFloat64(&h.sumSecBits, float64(ns)/float64(time.Second))
}

func (h *latencyHistogram) snapshot() HistogramSnapshot {
	// Load sumSecBits before buckets so observing a sum contribution guarantees
	// observing the prior bucket increment from observe(), preventing Sum > 0 with Count == 0.
	sum := math.Float64frombits(h.sumSecBits.Load())
	buckets := make(map[float64]uint64, latencyHistogramBuckets)
	var cum uint64
	for i := range latencyHistogramBuckets {
		cum += h.buckets[i].Load()
		buckets[latencyBucketBoundsSec[i]] = cum
	}
	total := cum + h.buckets[latencyHistogramBuckets].Load()
	return HistogramSnapshot{
		Buckets: buckets,
		Count:   total,
		Sum:     sum,
	}
}

func incrementBoundedTopicStat(m map[string]topicStat, topic string, countDelta, byteDelta int64) {
	if countDelta <= 0 && byteDelta <= 0 {
		return
	}
	key := overflowTopicLabel
	if _, exists := m[topic]; exists || len(m) < maxTrackedTopicLabels {
		key = topic
	}
	cur := m[key]
	cur.count += countDelta
	cur.bytes += max(byteDelta, 0)
	m[key] = cur
}

func appendTopicCounts(dst []TopicMessageMetricCount, result string, m map[string]topicStat) []TopicMessageMetricCount {
	for topic, st := range m {
		dst = append(dst, TopicMessageMetricCount{
			Result: result,
			Topic:  topic,
			Count:  st.count,
			Bytes:  st.bytes,
		})
	}
	return dst
}

func (b *Batch) recordTopicOutcome(topic string, success bool) {
	b.recordTopicOutcomeBytes(topic, 0, success)
}

func (b *Batch) recordTopicOutcomeBytes(topic string, byteSize int64, success bool) {
	b.recordSingleTopicStat(topic, 1, byteSize, success)
}

func (b *Batch) recordSingleTopicStat(topic string, count, byteSize int64, success bool) {
	if count <= 0 && byteSize <= 0 {
		return
	}
	b.metricMu.Lock()
	if success {
		if b.topicSuccessCounter == nil {
			b.topicSuccessCounter = make(map[string]topicStat)
		}
		incrementBoundedTopicStat(b.topicSuccessCounter, topic, count, byteSize)
	} else {
		if b.topicErrorCounter == nil {
			b.topicErrorCounter = make(map[string]topicStat)
		}
		incrementBoundedTopicStat(b.topicErrorCounter, topic, count, byteSize)
	}
	b.metricMu.Unlock()
}

func (b *Batch) recordBatchTopicOutcomes(topics map[string]int64, success bool) {
	if len(topics) == 0 {
		return
	}
	stats := make(map[string]topicStat, len(topics))
	for topic, count := range topics {
		stats[topic] = topicStat{count: count}
	}
	b.recordBatchTopicStats(stats, success)
}

func (b *Batch) recordBatchTopicStats(topics map[string]topicStat, success bool) {
	if len(topics) == 0 {
		return
	}
	b.metricMu.Lock()
	target := b.topicErrorCounter
	if success {
		if b.topicSuccessCounter == nil {
			b.topicSuccessCounter = make(map[string]topicStat)
		}
		target = b.topicSuccessCounter
	} else if b.topicErrorCounter == nil {
		b.topicErrorCounter = make(map[string]topicStat)
		target = b.topicErrorCounter
	}
	for topic, st := range topics {
		incrementBoundedTopicStat(target, topic, st.count, st.bytes)
	}
	b.metricMu.Unlock()
}

func (b *Batch) recordFlushReason(reason flushReason) {
	switch reason {
	case flushReasonSize:
		b.batchFlushSizeTotal.Add(1)
	case flushReasonBytes:
		b.batchFlushBytesTotal.Add(1)
	case flushReasonBatchEnd:
		b.batchFlushBatchEndTotal.Add(1)
	case flushReasonTicker:
		b.batchFlushTickerTotal.Add(1)
	case flushReasonShutdown:
		b.batchFlushShutdownTotal.Add(1)
	}
}

func unwrapFirstWriteError(err error) error {
	var writeErrors kafka.WriteErrors
	if errors.As(err, &writeErrors) {
		for _, we := range writeErrors {
			if we != nil {
				return we
			}
		}
	}
	return err
}

func (b *Batch) recordProduceErrorReason(err error) {
	target := unwrapFirstWriteError(err)
	var netErr net.Error
	switch {
	case errors.Is(target, kafka.MessageSizeTooLarge):
		b.errMessageTooLargeTotal.Add(1)
	case errors.Is(target, context.Canceled):
		b.errCanceledTotal.Add(1)
	case errors.Is(target, context.DeadlineExceeded),
		errors.Is(target, os.ErrDeadlineExceeded),
		errors.As(target, &netErr) && netErr.Timeout():
		b.errTimeoutTotal.Add(1)
	case errors.Is(target, kafka.TopicAuthorizationFailed),
		errors.Is(target, kafka.ClusterAuthorizationFailed),
		errors.Is(target, kafka.GroupAuthorizationFailed),
		errors.Is(target, kafka.SASLAuthenticationFailed):
		b.errAuthorizationTotal.Add(1)
	case errors.Is(target, kafka.NotLeaderForPartition),
		errors.Is(target, kafka.LeaderNotAvailable),
		errors.Is(target, kafka.UnknownTopicOrPartition),
		errors.Is(target, kafka.BrokerNotAvailable),
		errors.Is(target, kafka.NotEnoughReplicas),
		errors.Is(target, kafka.NotEnoughReplicasAfterAppend):
		b.errLeaderNotAvailableTotal.Add(1)
	default:
		b.errOtherTotal.Add(1)
	}
}

// RecordDCPEvents adds DCP event kind and mapper-skipped counts for a micro-batch.
func (b *Batch) RecordDCPEvents(mutations, deletions, expirations, skipped uint64) {
	if b == nil {
		return
	}
	if mutations > 0 {
		b.dcpEventMutationTotal.Add(mutations)
	}
	if deletions > 0 {
		b.dcpEventDeletionTotal.Add(deletions)
	}
	if expirations > 0 {
		b.dcpEventExpirationTotal.Add(expirations)
	}
	if skipped > 0 {
		b.eventSkippedTotal.Add(skipped)
	}
}

// RecordMapperDuration observes the time spent mapping a DCP micro-batch.
func (b *Batch) RecordMapperDuration(d time.Duration) {
	if b == nil {
		return
	}
	b.mapperDurationHist.observe(d)
}

func (b *Batch) recordCheckpointCommit(d time.Duration) {
	b.checkpointCommitTotal.Add(1)
	b.checkpointCommitHist.observe(d)
}

func (b *Batch) recordProduceMetrics(duration time.Duration, msgCount int, byteSize int64, err error) {
	dur := max(duration, 0)
	b.batchProduceHist.observe(dur)
	if err != nil {
		b.batchRequestErrorTotal.Add(1)
		b.recordProduceErrorReason(err)
	} else {
		b.batchRequestSuccessTotal.Add(1)
		b.lastProduceTimeUnixNano.Store(time.Now().UnixNano())
	}

	b.metricMu.Lock()
	if b.metric == nil {
		b.metric = &Metric{}
	}
	b.metric.BatchProduceLatency = dur.Milliseconds()
	b.lastBatchSize = int64(msgCount)
	b.lastBatchByteSize = byteSize
	b.metricMu.Unlock()
}

func (b *Batch) recordProcessLatency(eventTime time.Time) {
	if eventTime.IsZero() {
		return
	}
	dur := max(time.Since(eventTime), 0)
	b.processLatencyHist.observe(dur)

	b.metricMu.Lock()
	if b.metric == nil {
		b.metric = &Metric{}
	}
	b.metric.KafkaConnectorLatency = dur.Milliseconds()
	b.metricMu.Unlock()
}

// GetMetricSnapshot returns a thread-safe copy of the legacy Metric struct.
func (b *Batch) GetMetricSnapshot() *Metric {
	if b == nil {
		return &Metric{}
	}
	b.metricMu.Lock()
	defer b.metricMu.Unlock()
	if b.metric == nil {
		return &Metric{}
	}
	cp := *b.metric
	return &cp
}

// SnapshotMetrics copies all producer metric fields so Prometheus scrapes never hold locks across channel sends.
func (b *Batch) SnapshotMetrics() MetricSnapshot {
	var snap MetricSnapshot
	if b == nil {
		return snap
	}

	b.metricMu.Lock()
	if b.metric != nil {
		snap.KafkaConnectorLatencyMs = b.metric.KafkaConnectorLatency
		snap.BatchProduceLatencyMs = b.metric.BatchProduceLatency
	}
	snap.BatchSize = b.lastBatchSize
	snap.BatchByteSize = b.lastBatchByteSize

	var msgs []TopicMessageMetricCount
	total := len(b.topicSuccessCounter) + len(b.topicErrorCounter)
	if total > 0 {
		msgs = make([]TopicMessageMetricCount, 0, total)
		msgs = appendTopicCounts(msgs, "success", b.topicSuccessCounter)
		msgs = appendTopicCounts(msgs, "error", b.topicErrorCounter)
	}
	b.metricMu.Unlock()

	if len(msgs) > 1 {
		sort.Slice(msgs, func(i, j int) bool {
			if msgs[i].Result != msgs[j].Result {
				return msgs[i].Result < msgs[j].Result
			}
			return msgs[i].Topic < msgs[j].Topic
		})
	}
	snap.Messages = msgs

	snap.BatchInFlight = b.batchInFlight.Load()
	snap.BatchRequestSuccessTotal = b.batchRequestSuccessTotal.Load()
	snap.BatchRequestErrorTotal = b.batchRequestErrorTotal.Load()
	snap.BatchSplitTotal = b.batchSplitTotal.Load()
	snap.BatchFlushSizeTotal = b.batchFlushSizeTotal.Load()
	snap.BatchFlushBytesTotal = b.batchFlushBytesTotal.Load()
	snap.BatchFlushBatchEndTotal = b.batchFlushBatchEndTotal.Load()
	snap.BatchFlushTickerTotal = b.batchFlushTickerTotal.Load()
	snap.BatchFlushShutdownTotal = b.batchFlushShutdownTotal.Load()
	snap.ErrorMessageTooLargeTotal = b.errMessageTooLargeTotal.Load()
	snap.ErrorTimeoutTotal = b.errTimeoutTotal.Load()
	snap.ErrorAuthorizationTotal = b.errAuthorizationTotal.Load()
	snap.ErrorLeaderNotAvailableTotal = b.errLeaderNotAvailableTotal.Load()
	snap.ErrorCanceledTotal = b.errCanceledTotal.Load()
	snap.ErrorOtherTotal = b.errOtherTotal.Load()
	snap.DCPEventMutationTotal = b.dcpEventMutationTotal.Load()
	snap.DCPEventDeletionTotal = b.dcpEventDeletionTotal.Load()
	snap.DCPEventExpirationTotal = b.dcpEventExpirationTotal.Load()
	snap.EventSkippedTotal = b.eventSkippedTotal.Load()
	snap.CheckpointCommitTotal = b.checkpointCommitTotal.Load()
	if lastNs := b.lastProduceTimeUnixNano.Load(); lastNs > 0 {
		snap.LastProduceTimestampSec = float64(lastNs) / float64(time.Second)
	}
	if b.pipeline != nil {
		snap.PipelinePendingAcks = int64(b.pipeline.pendingCount())
		snap.PipelineSlotWaitTotal = b.pipeline.slotWaitTotal.Load()
		snap.PipelineKeyConflictWaitTotal = b.pipeline.keyConflictWaitTotal.Load()
	}
	snap.WriterPoolSize = b.writerPoolSize()
	if rp, ok := b.sinkResponseHandler.(rejectionMetricsProvider); ok {
		snap.RejectionLogSuccessTotal, snap.RejectionLogErrorTotal, snap.RejectionLogTruncatedTotal = rp.SnapshotRejectionMetrics()
	}
	snap.ProcessLatencyHistogram = b.processLatencyHist.snapshot()
	snap.BatchProduceLatencyHistogram = b.batchProduceHist.snapshot()
	snap.MapperDurationHistogram = b.mapperDurationHist.snapshot()
	snap.CheckpointCommitHistogram = b.checkpointCommitHist.snapshot()
	return snap
}
