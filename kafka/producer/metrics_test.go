package producer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/segmentio/kafka-go"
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

type stubRejectionMetricsHandler struct {
	gKafka.SinkResponseHandler
	ok, errCnt, trunc uint64
}

func (s *stubRejectionMetricsHandler) SnapshotRejectionMetrics() (uint64, uint64, uint64) {
	return s.ok, s.errCnt, s.trunc
}

func TestEnrichedProduceMetricsAndErrorClassification(t *testing.T) {
	rej := &stubRejectionMetricsHandler{ok: 3, errCnt: 1, trunc: 2}
	b := newBatch(time.Second, 0, &kafka.Writer{Addr: kafka.TCP("127.0.0.1:1")}, 2, 1024, 2, func() {}, rej)
	defer b.Close()

	// Exercise all 6 produce error classifications including WriteErrors unwrap.
	b.recordProduceMetrics(time.Millisecond, 1, 100, kafka.WriteErrors{nil, kafka.MessageSizeTooLarge})
	b.recordProduceMetrics(time.Millisecond, 1, 100, kafka.MessageTooLargeError{})
	b.recordProduceMetrics(time.Millisecond, 1, 100, context.DeadlineExceeded)
	b.recordProduceMetrics(time.Millisecond, 1, 100, os.ErrDeadlineExceeded)
	b.recordProduceMetrics(time.Millisecond, 1, 100, kafka.TopicAuthorizationFailed)
	b.recordProduceMetrics(time.Millisecond, 1, 100, kafka.NotLeaderForPartition)
	b.recordProduceMetrics(time.Millisecond, 1, 100, context.Canceled)
	b.recordProduceMetrics(time.Millisecond, 1, 100, errors.New("unexpected"))
	b.recordProduceMetrics(2*time.Millisecond, 2, 256, nil)

	// Flush reasons, split counter, DCP events, mapper duration, and checkpoint commit.
	b.recordFlushReason(flushReasonSize)
	b.recordFlushReason(flushReasonBytes)
	b.recordFlushReason(flushReasonBatchEnd)
	b.recordFlushReason(flushReasonTicker)
	b.recordFlushReason(flushReasonShutdown)
	b.batchSplitTotal.Add(4)
	b.RecordDCPEvents(10, 2, 1, 3)
	b.RecordMapperDuration(5 * time.Millisecond)
	b.recordCheckpointCommit(8 * time.Millisecond)
	b.recordTopicOutcomeBytes("orders", 420, true)

	// Nil receiver guards.
	var nilBatch *Batch
	nilBatch.RecordDCPEvents(1, 1, 1, 1)
	nilBatch.RecordMapperDuration(time.Millisecond)
	var nilProd *Producer
	nilProd.RecordDCPEvents(1, 1, 1, 1)
	nilProd.RecordMapperDuration(time.Millisecond)

	snap := b.SnapshotMetrics()
	if snap.ErrorMessageTooLargeTotal != 2 ||
		snap.ErrorTimeoutTotal != 2 ||
		snap.ErrorAuthorizationTotal != 1 ||
		snap.ErrorLeaderNotAvailableTotal != 1 ||
		snap.ErrorCanceledTotal != 1 ||
		snap.ErrorOtherTotal != 1 {
		t.Fatalf("unexpected error reason counts: %+v", snap)
	}
	if snap.BatchRequestErrorTotal != 8 || snap.BatchRequestSuccessTotal != 1 {
		t.Fatalf("expected 8 error / 1 success requests, got err=%d ok=%d",
			snap.BatchRequestErrorTotal, snap.BatchRequestSuccessTotal)
	}
	if snap.BatchFlushSizeTotal != 1 || snap.BatchFlushBytesTotal != 1 ||
		snap.BatchFlushBatchEndTotal != 1 || snap.BatchFlushTickerTotal != 1 || snap.BatchFlushShutdownTotal != 1 {
		t.Fatalf("unexpected flush reason counts: %+v", snap)
	}
	if snap.BatchSplitTotal != 4 || snap.DCPEventMutationTotal != 10 || snap.DCPEventDeletionTotal != 2 ||
		snap.DCPEventExpirationTotal != 1 || snap.EventSkippedTotal != 3 {
		t.Fatalf("unexpected split/dcp event counts: %+v", snap)
	}
	if snap.MapperDurationHistogram.Count != 1 || snap.CheckpointCommitTotal != 1 || snap.CheckpointCommitHistogram.Count != 1 {
		t.Fatalf("unexpected mapper/commit histograms: mapper=%d commit=%d/%d",
			snap.MapperDurationHistogram.Count, snap.CheckpointCommitTotal, snap.CheckpointCommitHistogram.Count)
	}
	if snap.LastProduceTimestampSec <= 0 || snap.WriterPoolSize != 1 {
		t.Fatalf("unexpected timestamp/pool size: ts=%f pool=%d", snap.LastProduceTimestampSec, snap.WriterPoolSize)
	}
	if snap.RejectionLogSuccessTotal != 3 || snap.RejectionLogErrorTotal != 1 || snap.RejectionLogTruncatedTotal != 2 {
		t.Fatalf("unexpected rejection metrics: ok=%d err=%d trunc=%d",
			snap.RejectionLogSuccessTotal, snap.RejectionLogErrorTotal, snap.RejectionLogTruncatedTotal)
	}
	var gotBytes int64
	for _, m := range snap.Messages {
		if m.Topic == "orders" && m.Result == "success" {
			gotBytes = m.Bytes
		}
	}
	if gotBytes != 420 {
		t.Fatalf("expected 420 recorded bytes for orders, got %d", gotBytes)
	}
}
