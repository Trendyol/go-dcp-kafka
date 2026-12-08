package producer

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestLatencyHistogramConcurrentAndBounds(t *testing.T) {
	var h latencyHistogram
	h.observe(-5 * time.Millisecond) // clamped to 0
	h.observe(500 * time.Microsecond)
	h.observe(2 * time.Second)
	h.observe(120 * time.Second) // +Inf bucket

	snap := h.snapshot()
	if snap.Count != 4 || snap.Sum <= 121.0 {
		t.Fatalf("unexpected histogram snapshot: count=%d sum=%f", snap.Count, snap.Sum)
	}
	if snap.Buckets[0.001] != 2 {
		t.Fatalf("expected 2 entries <= 1ms, got %d", snap.Buckets[0.001])
	}
	if snap.Buckets[60.0] != 3 {
		t.Fatalf("expected 3 entries <= 60s, got %d", snap.Buckets[60.0])
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				h.observe(10 * time.Millisecond)
				s := h.snapshot()
				if s.Sum > 0 && s.Count == 0 {
					t.Errorf("observed Sum=%f with Count=0", s.Sum)
				}
			}
		}()
	}
	wg.Wait()
}

func TestTopicCardinalityCapAndSnapshotCopy(t *testing.T) {
	b := newBatch(time.Second, 0, nil, 10, 1024, 1, nil, nil)
	defer b.Close()

	for i := range maxTrackedTopicLabels + 25 {
		b.recordTopicOutcome(fmt.Sprintf("topic-%04d", i), true)
	}
	b.recordTopicOutcome("err-topic", false)
	b.recordProcessLatency(time.Now().Add(-50 * time.Millisecond))
	b.recordProduceMetrics(25*time.Millisecond, 5, 512, nil)

	snap := b.SnapshotMetrics()
	if snap.BatchSize != 5 || snap.BatchByteSize != 512 || snap.BatchRequestSuccessTotal != 1 || snap.BatchRequestErrorTotal != 0 {
		t.Fatalf("unexpected snapshot gauges/counters: %+v", snap)
	}
	var overflow int64
	for _, entry := range snap.Messages {
		if entry.Result == "success" && entry.Topic == overflowTopicLabel {
			overflow = entry.Count
		}
	}
	if overflow != 25 {
		t.Fatalf("expected 25 overflowed topic counts, got %d", overflow)
	}

	// Mutating returned Metric copy must not affect internal metric state.
	m := b.GetMetricSnapshot()
	m.BatchProduceLatency = 999999
	if b.GetMetricSnapshot().BatchProduceLatency == 999999 {
		t.Fatal("GetMetricSnapshot returned shared pointer instead of copy")
	}

	var nilBatch *Batch
	if nilBatch.GetMetricSnapshot() == nil || nilBatch.SnapshotMetrics().BatchSize != 0 {
		t.Fatal("unexpected nil Batch snapshot behavior")
	}
}
