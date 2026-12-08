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
	bCancel.pipeline = newProducerPipeline(1, 1)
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

func TestPipelineFatalPropagationCompactionAndConflictBranches(t *testing.T) {
	var nilPipe *producerPipeline
	nilPipe.wake()
	if maxRetainedSliceCap(0) != defaultMaxRetainedKeys {
		t.Fatalf("expected defaultMaxRetainedKeys for sizeLimit=0")
	}

	p := newProducerPipeline(2, 4)
	p.recycleSlot(nil, 4)

	// Exercise batchSlot.reset when batchKeys exceeds maxCap (64).
	bigSlot := newBatchSlot(4)
	for i := range 70 {
		bigSlot.add(kafka.Message{Topic: "t", Key: []byte(fmt.Sprintf("k-%d", i))}, 10, time.Time{})
	}
	bigSlot.reset(4)
	if len(bigSlot.batchKeys) != 0 || bigSlot.byteSize != 0 {
		t.Fatalf("expected bigSlot reset cleanly")
	}

	// Exercise hasKeyConflictLocked when len(slotKeys) > len(activeKeys).
	p.mu.Lock()
	p.activeKeys["t\x00hit"] = 1
	if p.hasKeyConflictLocked(map[string]struct{}{"t\x00a": {}, "t\x00b": {}, "t\x00c": {}}) {
		t.Fatal("expected no key conflict")
	}
	if !p.hasKeyConflictLocked(map[string]struct{}{"t\x00a": {}, "t\x00hit": {}, "t\x00c": {}}) {
		t.Fatal("expected key conflict on larger slotKeys map")
	}
	delete(p.activeKeys, "t\x00hit")

	// Exercise popPendingLocked compaction and oversized cap (> 256) release.
	for range 130 {
		p.pendingAcks = append(p.pendingAcks, &pendingAckEntry{done: true})
	}
	for range 65 {
		p.popPendingLocked()
	}
	if p.pendingHead != 0 || len(p.pendingAcks) != 65 {
		t.Fatalf("expected compaction to head=0 len=65, got head=%d len=%d", p.pendingHead, len(p.pendingAcks))
	}
	p.pendingAcks = make([]*pendingAckEntry, 300)
	p.pendingHead = 299
	p.popPendingLocked()
	if p.pendingAcks != nil {
		t.Fatal("expected oversized pendingAcks released on empty")
	}
	p.pendingAcks = make([]*pendingAckEntry, 300)
	p.clearPendingLocked()
	if p.pendingAcks != nil {
		t.Fatal("expected oversized pendingAcks released by clearPendingLocked")
	}
	p.mu.Unlock()

	// Exercise acquireSlot / submit / submitSkipped fatal propagation (stopping vs non-stopping).
	b := newBatch(time.Second, 0, nil, 10, 1024*1024, 2, nil, nil)
	workerHold := make(chan struct{})
	b.pipeline.mu.Lock()
	b.pipeline.fatalErr = errors.New("async boom")
	b.pipeline.inFlight = 1
	b.pipeline.mu.Unlock()

	b.SetStopping(true)
	if b.pipeline.beginMapping(b) {
		t.Fatal("expected beginMapping=false when fatalErr set and stopping")
	}
	if _, ok := b.pipeline.acquireSlot(b, 2); ok {
		t.Fatal("expected acquireSlot=false when fatalErr set and stopping")
	}
	if b.pipeline.submit(b, newBatchSlot(2), nil, nil, false) {
		t.Fatal("expected submit=false when fatalErr set and stopping")
	}
	if b.pipeline.submitSkipped(b, nil, nil, false) {
		t.Fatal("expected submitSkipped=false when fatalErr set and stopping")
	}

	b.SetStopping(false)
	go func() {
		<-workerHold
		b.pipeline.mu.Lock()
		b.pipeline.inFlight = 0
		b.pipeline.cond.Broadcast()
		b.pipeline.mu.Unlock()
	}()
	close(workerHold)
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected acquireSlot to wait idle and re-panic fatalErr")
			}
		}()
		_, _ = b.pipeline.acquireSlot(b, 2)
	}()

	b.pipeline.mu.Lock()
	b.pipeline.fatalErr = errors.New("submit boom")
	b.pipeline.inMapping = 1
	b.pipeline.mu.Unlock()
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected submit to re-panic fatalErr")
			}
		}()
		_ = b.pipeline.submit(b, newBatchSlot(2), nil, nil, true)
	}()
	if b.pipeline.inMapping != 0 {
		t.Fatalf("expected inMapping=0 after submit fatal, got %d", b.pipeline.inMapping)
	}

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected submitSkipped to re-panic ackFn panic")
			}
		}()
		_ = b.pipeline.submitSkipped(b, func() { panic("ack panic") }, nil, false)
	}()

	b.pipeline.mu.Lock()
	b.pipeline.fatalErr = errors.New("preexisting fatal")
	b.pipeline.mu.Unlock()
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected submitSkipped to re-panic preexisting fatalErr")
			}
		}()
		_ = b.pipeline.submitSkipped(b, nil, nil, false)
	}()

	b.pipeline.mu.Lock()
	b.pipeline.canceled = true
	b.pipeline.mu.Unlock()
	if b.pipeline.beginMapping(b) {
		t.Fatal("expected beginMapping=false when canceled")
	}
	if _, ok := b.pipeline.acquireSlot(b, 2); ok {
		t.Fatal("expected acquireSlot=false when canceled")
	}
	if b.pipeline.submitSkipped(b, nil, nil, false) {
		t.Fatal("expected submitSkipped=false when canceled")
	}
	b.Close()

	// Default retention scales to maxInFlight * batchLimit so steady-state pipelines don't thrash activeKeys.
	if got := newProducerPipeline(4, 2000).maxRetainedKeys; got != 8000 {
		t.Fatalf("expected maxRetainedKeys=8000 for 4x2000, got %d", got)
	}

	// Exercise activeKeys map shrink when peakActiveKeys exceeds maxRetainedKeys (4096 when batchLimit=0).
	bShrink := newBatch(time.Second, 0, nil, 0, 10*1024*1024, 2, nil, nil)
	bShrink.writerOverride = &fakeMessageWriter{}
	bShrink.ProcessBatch(4100, func(i int) (time.Time, []kafka.Message) {
		return time.Now(), []kafka.Message{{Topic: "t", Key: []byte(fmt.Sprintf("key-%d", i))}}
	}, nil, nil)
	bShrink.Drain()
	if bShrink.pipeline.peakActiveKeys != 0 {
		t.Fatalf("expected activeKeys map reset after >4096 peak keys, got %d", bShrink.pipeline.peakActiveKeys)
	}
	bShrink.Close()

	// Spurious cond.Broadcast wakeups increment slotWaitTotal and keyConflictWaitTotal at most once per submit.
	bWait := newBatch(time.Second, 0, nil, 2, 1024, 2, nil, nil)
	bWait.writerOverride = &fakeMessageWriter{}
	bWait.pipeline.mu.Lock()
	bWait.pipeline.inFlight = bWait.pipeline.maxInFlight
	bWait.pipeline.activeKeys["t\x00shared"] = 1
	bWait.pipeline.mu.Unlock()

	slot := newBatchSlot(1)
	slot.add(kafka.Message{Topic: "t", Key: []byte("shared")}, 16, time.Now())
	doneWait := make(chan bool, 1)
	go func() {
		doneWait <- bWait.pipeline.submit(bWait, slot, nil, nil, false)
	}()
	for range 5 {
		time.Sleep(5 * time.Millisecond)
		bWait.pipeline.wake()
	}
	bWait.pipeline.mu.Lock()
	bWait.pipeline.inFlight = 0
	delete(bWait.pipeline.activeKeys, "t\x00shared")
	bWait.pipeline.cond.Broadcast()
	bWait.pipeline.mu.Unlock()
	if !<-doneWait {
		t.Fatal("expected blocked submit to succeed once slot and key cleared")
	}
	bWait.Drain()
	if got := bWait.pipeline.slotWaitTotal.Load(); got != 1 {
		t.Fatalf("expected slotWaitTotal=1 despite repeated broadcasts, got %d", got)
	}
	if got := bWait.pipeline.keyConflictWaitTotal.Load(); got != 1 {
		t.Fatalf("expected keyConflictWaitTotal=1 despite repeated broadcasts, got %d", got)
	}
	bWait.Close()
}
