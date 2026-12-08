package producer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestPipelineConcurrencyKeyOrderingAndFIFOAcks(t *testing.T) {
	var inFlight, maxInFlight atomic.Int32
	key1Entered := make(chan struct{})
	key1Release := make(chan struct{})
	key2Started := make(chan struct{})
	var keyOrderMu sync.Mutex
	var key1Order []string

	fw := &fakeMessageWriter{
		writeFn: func(_ context.Context, msgs []kafka.Message) error {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer inFlight.Add(-1)

			k := string(msgs[0].Key)
			val := string(msgs[0].Value)
			switch val {
			case "k1-first":
				close(key1Entered)
				<-key1Release
				keyOrderMu.Lock()
				key1Order = append(key1Order, val)
				keyOrderMu.Unlock()
			case "k2-fast":
				close(key2Started)
			case "k1-second":
				keyOrderMu.Lock()
				key1Order = append(key1Order, val)
				keyOrderMu.Unlock()
			}
			_ = k
			return nil
		},
	}

	b := newBatch(time.Second, 0, nil, 1, 1024*1024, 4, nil, nil)
	b.writerOverride = fw
	defer b.Close()

	var ackMu sync.Mutex
	var ackOrder []int
	recordAck := func(id int) func() {
		return func() {
			ackMu.Lock()
			ackOrder = append(ackOrder, id)
			ackMu.Unlock()
		}
	}

	// Batch 1 (k1-first) blocks on key1Release.
	b.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
		return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k1"), Value: []byte("k1-first")}}
	}, recordAck(1), nil)
	<-key1Entered

	// Batch 2 (k2-fast) runs CONCURRENTLY because key differs, and finishes before Batch 1!
	b.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
		return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k2"), Value: []byte("k2-fast")}}
	}, recordAck(2), nil)

	<-key2Started
	time.Sleep(20 * time.Millisecond)

	// Batch 2's ack MUST NOT fire before Batch 1 finishes (strict FIFO).
	ackMu.Lock()
	earlyAcks := len(ackOrder)
	ackMu.Unlock()
	if earlyAcks != 0 {
		t.Fatalf("expected 0 acks before batch 1 completes, got %v", earlyAcks)
	}

	// Batch 3 (skipped) queues behind Batch 1 & 2.
	b.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
		return time.Now(), nil
	}, recordAck(3), nil)

	// Batch 4 (k1-second) conflicts on key "k1" and must wait for k1-first.
	b4Done := make(chan struct{})
	go func() {
		defer close(b4Done)
		b.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
			return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k1"), Value: []byte("k1-second")}}
		}, recordAck(4), nil)
	}()

	time.Sleep(20 * time.Millisecond)
	close(key1Release)
	<-b4Done
	b.Drain()

	if maxInFlight.Load() < 2 {
		t.Fatalf("expected >= 2 concurrent in-flight writes, got %d", maxInFlight.Load())
	}
	if len(key1Order) != 2 || key1Order[0] != "k1-first" || key1Order[1] != "k1-second" {
		t.Fatalf("per-key ordering violated: %v", key1Order)
	}
	if len(ackOrder) != 4 || ackOrder[0] != 1 || ackOrder[1] != 2 || ackOrder[2] != 3 || ackOrder[3] != 4 {
		t.Fatalf("FIFO ack ordering violated: %v", ackOrder)
	}
}

func TestPipelineFatalErrorLatchingAndRingCompaction(t *testing.T) {
	// Exercise > 64 pending ack ring buffer compaction.
	fwOK := &fakeMessageWriter{}
	bOK := newBatch(time.Second, 0, nil, 10, 1024*1024, 4, nil, nil)
	bOK.writerOverride = fwOK
	var count atomic.Int32
	for i := range 100 {
		bOK.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
			return time.Now(), []kafka.Message{{Topic: "t", Key: []byte(fmt.Sprintf("k%d", i))}}
		}, func() { count.Add(1) }, nil)
	}
	bOK.Drain()
	bOK.Close()
	if count.Load() != 100 {
		t.Fatalf("expected 100 acks, got %d", count.Load())
	}

	// Fatal error stays latched across DrainErr until TakeFatalErr / Drain.
	fwErr := &fakeMessageWriter{
		writeFn: func(_ context.Context, _ []kafka.Message) error {
			return errors.New("fatal write failure")
		},
	}
	bErr := newBatch(time.Second, 0, nil, 1, 1024, 2, nil, nil)
	bErr.writerOverride = fwErr
	defer bErr.Close()

	var acked atomic.Bool
	bErr.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
		return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k1")}}
	}, func() { acked.Store(true) }, nil)

	if bErr.DrainErr() == nil {
		t.Fatal("expected DrainErr to return async fatal error")
	}
	if bErr.DrainErr() == nil {
		t.Fatal("expected DrainErr to keep async fatal error latched")
	}
	if acked.Load() {
		t.Fatal("failed pipelined batch must not be acked")
	}
	if bErr.TakeFatalErr() == nil {
		t.Fatal("expected TakeFatalErr to return latched error")
	}
	if bErr.TakeFatalErr() != nil {
		t.Fatal("expected TakeFatalErr to clear latched error")
	}
}

func TestPipelineAckPanicAndShutdownCancel(t *testing.T) {
	// Ack callback panic latches into pipeline fatal error and re-panics on Drain().
	b := newBatch(time.Second, 0, nil, 10, 1024, 2, nil, nil)
	b.writerOverride = &fakeMessageWriter{}
	defer b.Close()

	b.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
		return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k")}}
	}, func() { panic("ack exploded") }, nil)

	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected Drain to re-panic ack error")
			}
		}()
		b.Drain()
	}()

	// Pipelined shutdown cancellation wakes blocked waiter without latching fatal error.
	entered := make(chan struct{})
	bCancel := newBatch(time.Second, 0, nil, 1, 1024, 1, nil, nil)
	bCancel.pipeline = newProducerPipeline(1)
	bCancel.shutdownDrainTimeout = 50 * time.Millisecond
	bCancel.writerOverride = &fakeMessageWriter{
		writeFn: func(ctx context.Context, _ []kafka.Message) error {
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-ctx.Done()
			return ctx.Err()
		},
	}
	bCancel.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
		return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k1")}}
	}, nil, nil)
	<-entered

	blocked := make(chan struct{})
	go func() {
		defer close(blocked)
		bCancel.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
			return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k2")}}
		}, nil, nil)
	}()
	time.Sleep(15 * time.Millisecond)
	bCancel.Close()
	<-blocked
	if bCancel.TakeFatalErr() != nil {
		t.Fatal("expected no fatal error on pipelined shutdown cancel")
	}
}

func TestPipelineEmptyBatchNilAckDoesNotDeadlockAndForceCommitDrains(t *testing.T) {
	// Empty batch with nil ackFn/commitFn must release inMapping cleanly (no Drain deadlock).
	b := newBatch(time.Second, 0, nil, 10, 1024, 2, nil, nil)
	b.writerOverride = &fakeMessageWriter{}
	b.ProcessBatch(2, func(int) (time.Time, []kafka.Message) {
		return time.Now(), nil
	}, nil, nil)
	b.Drain()

	// With forceCommit=true, processBatchPipelined drains synchronously before returning.
	var writeDone atomic.Bool
	b.writerOverride = &fakeMessageWriter{
		writeFn: func(_ context.Context, _ []kafka.Message) error {
			time.Sleep(25 * time.Millisecond)
			writeDone.Store(true)
			return nil
		},
	}
	b.SetForceCommit(true)
	var acked atomic.Bool
	b.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
		return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k")}}
	}, func() { acked.Store(true) }, nil)
	if !writeDone.Load() || !acked.Load() {
		t.Fatalf("expected synchronous drain under forceCommit, got writeDone=%v acked=%v", writeDone.Load(), acked.Load())
	}
	b.Close()
}
