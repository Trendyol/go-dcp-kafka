package producer

import (
	"math"
	"sort"
	"sync/atomic"
	"time"
)

const (
	overflowTopicLabel      = "__other__"
	maxTrackedTopicLabels   = 1000
	latencyHistogramBuckets = 14
)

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

// TopicMessageMetricCount is a single snapshot entry for cbgo_kafka_connector_message_total.
type TopicMessageMetricCount struct {
	Result string
	Topic  string
	Count  int64
}

// MetricSnapshot is a thread-safe copy of producer metrics suitable for Prometheus scraping.
type MetricSnapshot struct {
	ProcessLatencyHistogram      HistogramSnapshot
	BatchProduceLatencyHistogram HistogramSnapshot
	Messages                     []TopicMessageMetricCount
	KafkaConnectorLatencyMs      int64
	BatchProduceLatencyMs        int64
	BatchSize                    int64
	BatchByteSize                int64
	BatchInFlight                int64
	BatchRequestSuccessTotal     uint64
	BatchRequestErrorTotal       uint64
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

func incrementBoundedTopicCounter(m map[string]int64, topic string, delta int64) {
	if delta <= 0 {
		return
	}
	if _, exists := m[topic]; exists || len(m) < maxTrackedTopicLabels {
		m[topic] += delta
		return
	}
	m[overflowTopicLabel] += delta
}

func appendTopicCounts(dst []TopicMessageMetricCount, result string, m map[string]int64) []TopicMessageMetricCount {
	for topic, count := range m {
		dst = append(dst, TopicMessageMetricCount{
			Result: result,
			Topic:  topic,
			Count:  count,
		})
	}
	return dst
}

func (b *Batch) recordTopicOutcome(topic string, success bool) {
	b.metricMu.Lock()
	if success {
		if b.topicSuccessCounter == nil {
			b.topicSuccessCounter = make(map[string]int64)
		}
		incrementBoundedTopicCounter(b.topicSuccessCounter, topic, 1)
	} else {
		if b.topicErrorCounter == nil {
			b.topicErrorCounter = make(map[string]int64)
		}
		incrementBoundedTopicCounter(b.topicErrorCounter, topic, 1)
	}
	b.metricMu.Unlock()
}

func (b *Batch) recordBatchTopicOutcomes(topics map[string]int64, success bool) {
	if len(topics) == 0 {
		return
	}
	b.metricMu.Lock()
	target := b.topicErrorCounter
	if success {
		if b.topicSuccessCounter == nil {
			b.topicSuccessCounter = make(map[string]int64)
		}
		target = b.topicSuccessCounter
	} else if b.topicErrorCounter == nil {
		b.topicErrorCounter = make(map[string]int64)
		target = b.topicErrorCounter
	}
	for topic, count := range topics {
		incrementBoundedTopicCounter(target, topic, count)
	}
	b.metricMu.Unlock()
}

func (b *Batch) recordProduceMetrics(duration time.Duration, msgCount int, byteSize int64, err error) {
	dur := max(duration, 0)
	b.batchProduceHist.observe(dur)
	if err != nil {
		b.batchRequestErrorTotal.Add(1)
	} else {
		b.batchRequestSuccessTotal.Add(1)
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

	total := len(b.topicSuccessCounter) + len(b.topicErrorCounter)
	if total > 0 {
		msgs := make([]TopicMessageMetricCount, 0, total)
		msgs = appendTopicCounts(msgs, "success", b.topicSuccessCounter)
		msgs = appendTopicCounts(msgs, "error", b.topicErrorCounter)
		sort.Slice(msgs, func(i, j int) bool {
			if msgs[i].Result != msgs[j].Result {
				return msgs[i].Result < msgs[j].Result
			}
			return msgs[i].Topic < msgs[j].Topic
		})
		snap.Messages = msgs
	}
	b.metricMu.Unlock()

	snap.BatchInFlight = b.batchInFlight.Load()
	snap.BatchRequestSuccessTotal = b.batchRequestSuccessTotal.Load()
	snap.BatchRequestErrorTotal = b.batchRequestErrorTotal.Load()
	snap.ProcessLatencyHistogram = b.processLatencyHist.snapshot()
	snap.BatchProduceLatencyHistogram = b.batchProduceHist.snapshot()
	return snap
}
