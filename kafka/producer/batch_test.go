package producer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-kafka/config"
	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/protocol"
)

type fakeMessageWriter struct {
	mu      sync.Mutex
	batches [][]kafka.Message
	writeFn func(ctx context.Context, msgs []kafka.Message) error
	closed  atomic.Int32
}

func (f *fakeMessageWriter) WriteMessages(ctx context.Context, msgs ...kafka.Message) error {
	cp := make([]kafka.Message, len(msgs))
	copy(cp, msgs)
	if f.writeFn != nil {
		if err := f.writeFn(ctx, cp); err != nil {
			return err
		}
	}
	f.mu.Lock()
	f.batches = append(f.batches, cp)
	f.mu.Unlock()
	return nil
}

func (f *fakeMessageWriter) Close() error {
	f.closed.Add(1)
	return nil
}

func (f *fakeMessageWriter) recordedBatches() [][]kafka.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]kafka.Message, len(f.batches))
	copy(out, f.batches)
	return out
}

type recordingSinkHandler struct {
	mu        sync.Mutex
	initCalls int
	initPanic any
	successes []string
	errors    []string
	onErrFn   func(ctx *gKafka.SinkResponseHandlerContext)
}

func (r *recordingSinkHandler) OnInit(_ *gKafka.SinkResponseHandlerInitContext) {
	r.initCalls++
	if r.initPanic != nil {
		panic(r.initPanic)
	}
}

func (r *recordingSinkHandler) OnSuccess(ctx *gKafka.SinkResponseHandlerContext) {
	r.mu.Lock()
	r.successes = append(r.successes, string(ctx.Message.Key))
	r.mu.Unlock()
}

func (r *recordingSinkHandler) OnError(ctx *gKafka.SinkResponseHandlerContext) {
	if r.onErrFn != nil {
		r.onErrFn(ctx)
	}
	r.mu.Lock()
	r.errors = append(r.errors, string(ctx.Message.Key))
	r.mu.Unlock()
}

type stubClient struct {
	gKafka.Client
}

func (stubClient) Producer(_ func([]kafka.Message, error)) *kafka.Writer {
	return &kafka.Writer{Addr: kafka.TCP("127.0.0.1:1")}
}

func TestNewProducerValidationAndDefaultCompletion(t *testing.T) {
	if _, err := NewProducer(nil, &config.Connector{}, nil, nil, nil); err == nil {
		t.Fatal("expected error for nil client")
	}
	if _, err := NewProducer(stubClient{}, nil, nil, nil, nil); err == nil {
		t.Fatal("expected error for nil config")
	}
	if _, err := NewProducer(stubClient{}, &config.Connector{
		Kafka: config.Kafka{ProducerBatchBytes: "bad"},
	}, nil, nil, nil); err == nil {
		t.Fatal("expected error for invalid ProducerBatchBytes")
	}

	// OnInit panic closes writer cleanly.
	cfg := &config.Connector{Kafka: config.Kafka{Brokers: []string{"127.0.0.1:1"}}}
	cfg.ApplyDefaults()
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic from OnInit")
			}
		}()
		_, _ = NewProducer(stubClient{}, cfg, nil, &recordingSinkHandler{initPanic: "boom"}, nil)
	}()

	DefaultCompletion([]kafka.Message{{WriterData: "ok"}}, nil)
	DefaultCompletion([]kafka.Message{{WriterData: "fail"}}, errors.New("err"))

	var nilProd *Producer
	nilProd.StartBatch()
	nilProd.Produce(nil, time.Now(), nil, true)
	nilProd.ProcessBatch(0, nil, nil, nil)
	nilProd.Drain()
	nilProd.FlushPendingCommit()
	nilProd.MarkShuttingDown()
	nilProd.SetStopping(true)
	nilProd.SetForceCommit(true)
	nilProd.Cancel()
	if !nilProd.IsClosed() || nilProd.IsStopping() || nilProd.IsShuttingDown() || nilProd.Close() != nil {
		t.Fatal("unexpected nil Producer behavior")
	}
	if nilProd.GetMetric() == nil || nilProd.DrainErr() != nil || nilProd.TakeFatalErr() != nil {
		t.Fatal("unexpected nil Producer metrics/errors")
	}
}

func TestAddMessagesDefersAckAndChunksByBytes(t *testing.T) {
	msgA := kafka.Message{Topic: "t", Key: []byte("k1"), Value: []byte("12345")}
	msgB := kafka.Message{Topic: "t", Key: []byte("k2"), Value: []byte("12345")}
	msgOversized := kafka.Message{Topic: "t", Key: []byte("k3"), Value: make([]byte, 200)}
	twoMsgLimit := totalSizeOfMessages([]kafka.Message{msgA, msgB})

	var acked atomic.Int32
	var committed atomic.Int32
	fw := &fakeMessageWriter{
		writeFn: func(_ context.Context, _ []kafka.Message) error {
			// Verify ack has NOT fired before the first flush completes!
			if acked.Load() > 0 && committed.Load() == 0 {
				t.Error("unexpected ack before flush completed")
			}
			return nil
		},
	}

	// Exact limit for 2 messages: adding 2 keeps them in 1 batch, then flushes post-append.
	b := newBatch(time.Second, nil, 10, twoMsgLimit, 1, func() { committed.Add(1) }, nil)
	b.manualCommit = true
	b.writerOverride = fw
	defer b.Close()

	ctx1 := &models.ListenerContext{Ack: func() { acked.Add(1) }}
	b.AddMessages(ctx1, []kafka.Message{msgA}, time.Now(), true)
	if acked.Load() != 0 {
		t.Fatalf("ctx1 must NOT be acked before Kafka flush succeeds (got %d)", acked.Load())
	}

	ctx2 := &models.ListenerContext{Ack: func() { acked.Add(1) }}
	b.AddMessages(ctx2, []kafka.Message{msgB}, time.Now(), true)
	if acked.Load() != 2 || len(fw.recordedBatches()) != 1 || len(fw.recordedBatches()[0]) != 2 {
		t.Fatalf("expected 1 exact-fit batch of 2 messages with 2 acks, got batches=%d acked=%d",
			len(fw.recordedBatches()), acked.Load())
	}

	// Adding msgA then oversized message pre-flushes msgA first, then emits oversized alone (PR #104).
	ctx3 := &models.ListenerContext{Ack: func() { acked.Add(1) }}
	ctx4 := &models.ListenerContext{Ack: func() { acked.Add(1) }}
	b.AddMessages(ctx3, []kafka.Message{msgA}, time.Now(), true)
	b.AddMessages(ctx4, []kafka.Message{msgOversized}, time.Now(), true)

	batches := fw.recordedBatches()
	if len(batches) != 3 || len(batches[1]) != 1 || string(batches[1][0].Key) != "k1" ||
		len(batches[2]) != 1 || string(batches[2][0].Key) != "k3" {
		t.Fatalf("unexpected pre-append chunking batches: %d", len(batches))
	}
	if acked.Load() != 4 {
		t.Fatalf("expected 4 total acks, got %d", acked.Load())
	}
}

func TestAddMessagesNoIdleCommitAndRebalance(t *testing.T) {
	var commits atomic.Int32
	fw := &fakeMessageWriter{}
	b := newBatch(20*time.Millisecond, nil, 10, 1024, 1, func() { commits.Add(1) }, nil)
	b.manualCommit = true
	b.writerOverride = fw

	b.FlushMessages()
	if commits.Load() != 0 {
		t.Fatalf("expected 0 commits on idle flush, got %d", commits.Load())
	}

	var acked atomic.Int32
	b.AddMessages(&models.ListenerContext{Ack: func() { acked.Add(1) }}, []kafka.Message{{Topic: "t", Key: []byte("k")}}, time.Now(), true)
	// Rebalance drops ONLY un-acked messages so they replay safely.
	b.PrepareStartRebalancing()
	b.AddMessages(&models.ListenerContext{Ack: func() { acked.Add(1) }}, []kafka.Message{{Topic: "t", Key: []byte("ignored")}}, time.Now(), true)
	b.FlushMessages()
	if acked.Load() != 0 || len(fw.recordedBatches()) != 0 {
		t.Fatalf("expected buffered un-acked messages cleared during rebalance without acking")
	}

	b.PrepareEndRebalancing()
	b.StartBatchTicker()
	b.AddMessages(&models.ListenerContext{Ack: func() { acked.Add(1) }}, []kafka.Message{{Topic: "t", Key: []byte("after")}}, time.Now(), true)

	deadline := time.Now().Add(time.Second)
	for acked.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if acked.Load() != 1 || commits.Load() != 1 {
		t.Fatalf("expected ticker flush to deliver, ack, and commit message, got acked=%d commits=%d", acked.Load(), commits.Load())
	}
	b.Close()
	b.Close() // idempotent
}

func TestProcessBatchSyncErrorHandlingAndMessageTooLargeRetry(t *testing.T) {
	t.Run("WriteErrors matched and mismatched", func(t *testing.T) {
		sh := &recordingSinkHandler{}
		fw := &fakeMessageWriter{
			writeFn: func(_ context.Context, _ []kafka.Message) error {
				return fmt.Errorf("wrapped: %w", kafka.WriteErrors{nil, errors.New("bad msg")})
			},
		}
		b := newBatch(time.Second, nil, 10, 1024*1024, 1, nil, sh)
		b.writerOverride = fw
		defer b.Close()

		var acked bool
		b.ProcessBatch(2, func(i int) (time.Time, []kafka.Message) {
			return time.Now(), []kafka.Message{{Topic: "t", Key: []byte(fmt.Sprintf("k%d", i))}}
		}, func() { acked = true }, nil)

		if !acked || len(sh.successes) != 1 || sh.successes[0] != "k0" || len(sh.errors) != 1 || sh.errors[0] != "k1" {
			t.Fatalf("unexpected WriteErrors result: acked=%v ok=%v err=%v", acked, sh.successes, sh.errors)
		}

		// Mismatched WriteErrors reports all messages as errors without panicking.
		sh.successes, sh.errors = nil, nil
		fw.writeFn = func(_ context.Context, _ []kafka.Message) error {
			return kafka.WriteErrors{errors.New("only one")}
		}
		b.ProcessBatch(2, func(i int) (time.Time, []kafka.Message) {
			return time.Now(), []kafka.Message{{Topic: "t", Key: []byte(fmt.Sprintf("m%d", i))}}
		}, nil, nil)
		if len(sh.errors) != 2 {
			t.Fatalf("expected 2 errors on length mismatch, got %v", sh.errors)
		}
	})

	t.Run("MessageTooLargeError retries Remaining siblings", func(t *testing.T) {
		sh := &recordingSinkHandler{}
		attempt := 0
		fw := &fakeMessageWriter{
			writeFn: func(_ context.Context, msgs []kafka.Message) error {
				attempt++
				if attempt == 1 {
					return kafka.MessageTooLargeError{
						Message:   msgs[1],
						Remaining: []kafka.Message{msgs[0], msgs[2]},
					}
				}
				return nil
			},
		}
		b := newBatch(time.Second, nil, 10, 1024*1024, 1, nil, sh)
		b.writerOverride = fw
		defer b.Close()

		b.ProcessBatch(3, func(i int) (time.Time, []kafka.Message) {
			return time.Now(), []kafka.Message{{Topic: "t", Key: []byte(fmt.Sprintf("k%d", i))}}
		}, nil, nil)

		if attempt != 2 || len(sh.errors) != 1 || sh.errors[0] != "k1" || len(sh.successes) != 2 {
			t.Fatalf("expected sibling retry: attempt=%d ok=%v err=%v", attempt, sh.successes, sh.errors)
		}

		// MessageTooLargeError without Remaining still reports siblings to OnError (zero drops).
		sh.successes, sh.errors = nil, nil
		fw.writeFn = func(_ context.Context, msgs []kafka.Message) error {
			return kafka.MessageTooLargeError{Message: msgs[0]}
		}
		b.ProcessBatch(2, func(i int) (time.Time, []kafka.Message) {
			return time.Now(), []kafka.Message{{Topic: "t", Key: []byte(fmt.Sprintf("s%d", i))}}
		}, nil, nil)
		if len(sh.errors) != 2 {
			t.Fatalf("expected both messages reported to OnError when Remaining is empty, got %v", sh.errors)
		}
	})

	t.Run("Default error without handler panics or latches while stopping", func(t *testing.T) {
		fw := &fakeMessageWriter{
			writeFn: func(_ context.Context, _ []kafka.Message) error {
				return errors.New("dial http://u:secret@broker:9092 refused")
			},
		}
		b := newBatch(time.Second, nil, 10, 1024, 1, nil, nil)
		b.writerOverride = fw
		defer b.Close()

		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("expected panic without SinkResponseHandler")
				}
			}()
			b.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
				return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k")}}
			}, nil, nil)
		}()

		b.SetStopping(true)
		var acked bool
		b.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
			return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k")}}
		}, func() { acked = true }, nil)
		if acked {
			t.Fatal("must not ack failed batch")
		}
		if b.TakeFatalErr() == nil {
			t.Fatal("expected fatal error latched during stopping")
		}
	})

	t.Run("All-skipped batch acks in auto mode and commits only in manual mode", func(t *testing.T) {
		var ackedAuto, committedAuto bool
		bAuto := newBatch(time.Second, nil, 10, 1024, 1, nil, nil)
		bAuto.writerOverride = &fakeMessageWriter{}
		defer bAuto.Close()

		bAuto.ProcessBatch(3, func(int) (time.Time, []kafka.Message) {
			return time.Now(), nil
		}, func() { ackedAuto = true }, func() { committedAuto = true })
		if !ackedAuto || committedAuto {
			t.Fatalf("auto mode: expected ack without commit, got acked=%v committed=%v", ackedAuto, committedAuto)
		}

		var ackedManual, committedManual bool
		bManual := newBatch(time.Second, nil, 10, 1024, 1, nil, nil)
		bManual.manualCommit = true
		bManual.writerOverride = &fakeMessageWriter{}
		defer bManual.Close()

		bManual.ProcessBatch(3, func(int) (time.Time, []kafka.Message) {
			return time.Now(), nil
		}, func() { ackedManual = true }, func() { committedManual = true })
		if !ackedManual || !committedManual {
			t.Fatalf("manual mode: expected ack and commit for filtered batch, got acked=%v committed=%v", ackedManual, committedManual)
		}
	})
}

func TestShutdownCancellationDoesNotAckOrPanic(t *testing.T) {
	started := make(chan struct{})
	sh := &recordingSinkHandler{}
	fw := &fakeMessageWriter{
		writeFn: func(ctx context.Context, _ []kafka.Message) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		},
	}
	b := newBatch(time.Second, nil, 10, 1024, 1, nil, sh)
	b.shutdownDrainTimeout = 80 * time.Millisecond
	b.writerOverride = fw

	var acked atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
			return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k")}}
		}, func() { acked.Store(true) }, nil)
	}()

	<-started
	startClose := time.Now()
	b.Close()
	<-done

	if time.Since(startClose) > 2*time.Second {
		t.Fatalf("Close exceeded bounded drain timeout: %v", time.Since(startClose))
	}
	if acked.Load() {
		t.Fatal("canceled batch must NOT be acked")
	}
	if len(sh.errors) != 0 {
		t.Fatalf("shutdown cancellation must NOT call OnError, got %v", sh.errors)
	}
	if b.TakeFatalErr() != nil {
		t.Fatal("shutdown cancellation must NOT latch fatal error")
	}
}

func TestProducerWrappersAndShutdownCancelDuringOnError(t *testing.T) {
	cfg := &config.Connector{
		Dcp: dcpConfig.Dcp{
			Checkpoint: dcpConfig.Checkpoint{Type: "manual"},
		},
		Kafka: config.Kafka{
			Brokers:                     []string{"127.0.0.1:1"},
			ProducerBatchSize:           4,
			ProducerBatchBytes:          1024,
			ProducerBatchTickerDuration: 25 * time.Millisecond,
			ConcurrentRequest:           2,
		},
	}
	var commits atomic.Int32
	sh := &recordingSinkHandler{}
	p, err := NewProducer(stubClient{}, cfg, func() { commits.Add(1) }, sh, nil)
	if err != nil {
		t.Fatal(err)
	}
	fw := &fakeMessageWriter{}
	p.ProducerBatch.writerOverride = fw

	p.StartBatch()
	var acked atomic.Int32
	p.Produce(&models.ListenerContext{Ack: func() { acked.Add(1) }}, time.Now(), []kafka.Message{{Topic: "t", Key: []byte("a")}}, true)
	p.Produce(&models.ListenerContext{Ack: func() { acked.Add(1) }}, time.Now(), nil, true) // queued behind buffered "a"
	p.ProducerBatch.FlushMessages()
	p.Produce(&models.ListenerContext{Ack: func() { acked.Add(1) }}, time.Now(), nil, true) // empty buffer -> immediate ack
	p.FlushPendingCommit()

	if acked.Load() != 3 || commits.Load() != 2 {
		t.Fatalf("expected 3 acks and 2 synchronous manual commits, got acked=%d commits=%d", acked.Load(), commits.Load())
	}

	// Exercise multi-slot pipelined chunking by byte limit.
	p.ProcessBatch(5, func(i int) (time.Time, []kafka.Message) {
		return time.Now(), []kafka.Message{{Topic: "t", Key: []byte(fmt.Sprintf("p%d", i)), Value: make([]byte, 400)}}
	}, func() { acked.Add(1) }, nil)
	p.Drain()
	if p.GetMetric() == nil || p.SnapshotMetrics().BatchRequestSuccessTotal == 0 {
		t.Fatal("expected recorded producer metrics")
	}

	// Exercise default error path with SinkResponseHandler.
	fw.writeFn = func(_ context.Context, _ []kafka.Message) error {
		return errors.New("generic broker error")
	}
	p.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
		return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("err-key")}}
	}, nil, nil)
	p.Drain()
	if len(sh.errors) == 0 {
		t.Fatal("expected OnError called for default error")
	}

	// Exercise OnError panicking with context.Canceled after Cancel() -> treated as clean shutdown cancel.
	var b2 *Batch
	sh2 := &recordingSinkHandler{
		onErrFn: func(_ *gKafka.SinkResponseHandlerContext) {
			b2.Cancel()
			panic(fmt.Errorf("dlq canceled: %w", context.Canceled))
		},
	}
	b2 = newBatch(time.Second, nil, 10, 1024, 1, nil, sh2)
	b2.writerOverride = &fakeMessageWriter{
		writeFn: func(_ context.Context, _ []kafka.Message) error {
			return errors.New("initial write err")
		},
	}
	b2.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
		return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k")}}
	}, nil, nil)
	if b2.TakeFatalErr() != nil {
		t.Fatal("shutdown-canceled OnError panic must not latch fatal error")
	}
	b2.Close()

	p.SetForceCommit(true)
	p.SetStopping(true)
	if !p.IsStopping() {
		t.Fatal("expected IsStopping true")
	}
	p.MarkShuttingDown()
	if !p.IsShuttingDown() {
		t.Fatal("expected IsShuttingDown true")
	}
	p.Cancel()
	if !p.IsClosed() {
		t.Fatal("expected IsClosed true")
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestOnErrorCancelDoesNotAckAndSyncFatalRepanicsAfterStopping(t *testing.T) {
	// If reqCtx is canceled inside OnError and handler returns without panicking, must NOT ack.
	var b *Batch
	sh := &recordingSinkHandler{
		onErrFn: func(_ *gKafka.SinkResponseHandlerContext) {
			b.Cancel()
		},
	}
	b = newBatch(time.Second, nil, 10, 1024, 1, nil, sh)
	b.writerOverride = &fakeMessageWriter{
		writeFn: func(_ context.Context, _ []kafka.Message) error {
			return errors.New("broker write error")
		},
	}
	var acked bool
	b.ProcessBatch(2, func(i int) (time.Time, []kafka.Message) {
		return time.Now(), []kafka.Message{{Topic: "t", Key: []byte(fmt.Sprintf("k%d", i))}}
	}, func() { acked = true }, nil)
	if acked {
		t.Fatal("must NOT ack when reqCtx was canceled inside OnError")
	}
	if len(sh.errors) != 1 {
		t.Fatalf("expected loop to exit immediately after cancel, got %d OnError calls", len(sh.errors))
	}
	b.Close()

	// WriteTimeout in finite mode non-explicit shutdown must still latch as fatal.
	bTimeout := newBatch(time.Second, nil, 10, 1024, 1, nil, nil)
	bTimeout.finiteMode = true
	bTimeout.writerOverride = &fakeMessageWriter{
		writeFn: func(_ context.Context, _ []kafka.Message) error {
			return context.DeadlineExceeded
		},
	}
	bTimeout.MarkShuttingDown()
	bTimeout.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
		return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k")}}
	}, nil, nil)
	if bTimeout.TakeFatalErr() == nil {
		t.Fatal("expected DeadlineExceeded latched as fatal in finite mode when not explicitly closed")
	}
	bTimeout.Close()

	// Non-finite shutdown (e.g. SIGTERM) treats DeadlineExceeded and all-shutdown WriteErrors as cancellation,
	// while mixed WriteErrors containing a real broker error remain fatal.
	bSigterm := newBatch(time.Second, nil, 10, 1024, 1, nil, nil)
	bSigterm.MarkShuttingDown()
	if !bSigterm.isShutdownCancellation(kafka.WriteErrors{nil, context.DeadlineExceeded, context.Canceled}) {
		t.Fatal("expected all-shutdown kafka.WriteErrors treated as cancellation")
	}
	if bSigterm.isShutdownCancellation(kafka.WriteErrors{context.DeadlineExceeded, errors.New("broker auth failed")}) {
		t.Fatal("expected mixed kafka.WriteErrors NOT treated as cancellation")
	}
	bSigterm.Close()

	// Latched syncFatal re-panics on subsequent processBatchSync once stopping is cleared.
	bRebal := newBatch(time.Second, nil, 10, 1024, 1, nil, nil)
	bRebal.writerOverride = &fakeMessageWriter{
		writeFn: func(_ context.Context, _ []kafka.Message) error {
			return errors.New("rebalance straggler fatal")
		},
	}
	bRebal.SetStopping(true)
	bRebal.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
		return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k")}}
	}, nil, nil)
	bRebal.SetStopping(false)
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected latched syncFatal to re-panic after stopping cleared")
			}
		}()
		bRebal.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
			return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("next")}}
		}, nil, nil)
	}()
	bRebal.Close()
}

func encodeRecordBatchV2Size(t *testing.T, msgs []kafka.Message) int64 {
	t.Helper()
	recs := make([]protocol.Record, len(msgs))
	for i, m := range msgs {
		var key, val protocol.Bytes
		if m.Key != nil {
			key = protocol.NewBytes(m.Key)
		}
		if m.Value != nil {
			val = protocol.NewBytes(m.Value)
		}
		recs[i] = protocol.Record{
			Time:    m.Time,
			Key:     key,
			Value:   val,
			Headers: m.Headers,
		}
	}
	rs := protocol.RecordSet{
		Version: 2,
		Records: protocol.NewRecordReader(recs...),
	}
	n, err := rs.WriteTo(io.Discard)
	if err != nil {
		t.Fatalf("RecordSet.WriteTo: %v", err)
	}
	return n - 4 // subtract 4-byte RecordSet length prefix to get RecordBatch v2 sizeInBytes
}

func TestTotalSizeOfMessagesBoundsRecordBatchV2WireSize(t *testing.T) {
	if got := totalSizeOfMessages(nil); got != 0 {
		t.Fatalf("expected 0 for empty slice, got %d", got)
	}

	manyHeaders := make([]kafka.Header, 128)
	for i := range manyHeaders {
		manyHeaders[i] = kafka.Header{
			Key:   string(make([]byte, 100)),
			Value: make([]byte, 100),
		}
	}
	baseTime := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

	cases := []struct {
		name string
		msgs []kafka.Message
	}{
		{name: "single nil message", msgs: []kafka.Message{{Topic: "t"}}},
		{name: "single empty slices", msgs: []kafka.Message{{Topic: "t", Key: []byte{}, Value: []byte{}}}},
		{name: "single 1MiB boundary", msgs: []kafka.Message{{Topic: "t", Value: make([]byte, 1048554)}}},
		{
			name: "two 512KiB boundary",
			msgs: []kafka.Message{
				{Topic: "t", Value: make([]byte, 524266)},
				{Topic: "t", Value: make([]byte, 524266)},
			},
		},
		{name: "128 large headers", msgs: []kafka.Message{{Topic: "t", Value: make([]byte, 1024), Headers: manyHeaders}}},
		{
			name: "wide timestamp deltas and zero time",
			msgs: []kafka.Message{
				{Topic: "t", Time: baseTime, Value: make([]byte, 349500)},
				{Topic: "t", Time: baseTime.AddDate(10, 0, 0), Value: make([]byte, 349500)},
				{Topic: "t", Time: baseTime.AddDate(-10, 0, 0), Value: make([]byte, 349500)},
				{Topic: "t", Value: make([]byte, 128)},
			},
		},
		{
			name: "large key and value with headers",
			msgs: []kafka.Message{
				{Topic: "t", Key: make([]byte, 100*1024), Value: make([]byte, 500*1024), Headers: manyHeaders},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			est := totalSizeOfMessages(tc.msgs)
			wire := encodeRecordBatchV2Size(t, tc.msgs)
			if est < wire {
				t.Fatalf("estimate %d undercounted actual RecordBatch v2 wire size %d", est, wire)
			}
			// Verify tightness: worst-case timestampDelta + offsetDelta varint margin is small per record.
			maxOverhead := int64(len(tc.msgs)) * 20
			if est-wire > maxOverhead {
				t.Fatalf("estimate %d exceeded wire size %d by more than %d bytes", est, wire, maxOverhead)
			}
		})
	}

	// Verify two 524,266-byte values (which previously summed to <= 1 MiB under v1 sizing
	// and produced a 1,048,615-byte RecordBatch exceeding Kafka's 1,048,588-byte default)
	// are now split into 2 separate batches across sync, pipelined, and AddMessages paths.
	const oneMiB = 1024 * 1024
	const brokerDefaultMax = 1048588
	pair := []kafka.Message{
		{Topic: "t", Key: []byte("k1"), Value: make([]byte, 524266)},
		{Topic: "t", Key: []byte("k2"), Value: make([]byte, 524266)},
	}
	for _, conc := range []int{1, 4} {
		fw := &fakeMessageWriter{}
		b := newBatch(time.Second, nil, 100, oneMiB, conc, nil, nil)
		b.writerOverride = fw
		b.ProcessBatch(len(pair), func(i int) (time.Time, []kafka.Message) {
			return baseTime, []kafka.Message{pair[i]}
		}, nil, nil)
		b.Close()
		batches := fw.recordedBatches()
		if len(batches) != 2 {
			t.Fatalf("conc=%d: expected 2 batches for two 524,266B values, got %d", conc, len(batches))
		}
		for i, batchMsgs := range batches {
			if wire := encodeRecordBatchV2Size(t, batchMsgs); wire > brokerDefaultMax {
				t.Fatalf("conc=%d batch %d wire size %d exceeds broker default %d", conc, i, wire, brokerDefaultMax)
			}
		}
	}
	// Verify AddMessages path as well.
	fwAdd := &fakeMessageWriter{}
	bAdd := newBatch(time.Second, nil, 100, oneMiB, 1, nil, nil)
	bAdd.writerOverride = fwAdd
	for _, msg := range pair {
		bAdd.AddMessages(nil, []kafka.Message{msg}, baseTime, true)
	}
	bAdd.FlushMessages()
	bAdd.Close()
	if got := len(fwAdd.recordedBatches()); got != 2 {
		t.Fatalf("AddMessages: expected 2 batches for two 524,266B values, got %d", got)
	}
}

func topicCounts(snap MetricSnapshot, topic string) (okCount, errCount int64) {
	for _, entry := range snap.Messages {
		if entry.Topic != topic {
			continue
		}
		if entry.Result == "success" {
			okCount += entry.Count
		} else {
			errCount += entry.Count
		}
	}
	return okCount, errCount
}

func TestBrokerMessageSizeTooLargeBisectsAndPreservesOrder(t *testing.T) {
	t.Run("no handler splits WriteErrors and skips succeeded siblings", func(t *testing.T) {
		var delivered []string
		fw := &fakeMessageWriter{
			writeFn: func(_ context.Context, msgs []kafka.Message) error {
				if len(msgs) == 5 {
					// Index 0 succeeded on another partition; indices 1..4 hit MessageSizeTooLarge.
					delivered = append(delivered, string(msgs[0].Key))
					return kafka.WriteErrors{
						nil,
						kafka.MessageSizeTooLarge,
						kafka.MessageSizeTooLarge,
						kafka.MessageSizeTooLarge,
						kafka.MessageSizeTooLarge,
					}
				}
				if len(msgs) > 2 {
					errs := make(kafka.WriteErrors, len(msgs))
					for i := range errs {
						errs[i] = kafka.MessageSizeTooLarge
					}
					return errs
				}
				for _, m := range msgs {
					delivered = append(delivered, string(m.Key))
				}
				return nil
			},
		}
		b := newBatch(time.Second, nil, 100, 1024*1024, 1, nil, nil)
		b.writerOverride = fw
		defer b.Close()

		input := []kafka.Message{
			{Topic: "t", Key: []byte("m0")},
			{Topic: "t", Key: []byte("m1")},
			{Topic: "t", Key: []byte("m2")},
			{Topic: "t", Key: []byte("m3")},
			{Topic: "t", Key: []byte("m4")},
		}
		b.ProcessBatch(len(input), func(i int) (time.Time, []kafka.Message) {
			return time.Now(), []kafka.Message{input[i]}
		}, nil, nil)

		want := []string{"m0", "m1", "m2", "m3", "m4"}
		if !slices.Equal(delivered, want) {
			t.Fatalf("delivered order mismatch: got %v want %v", delivered, want)
		}
		snap := b.SnapshotMetrics()
		okCount, errCount := topicCounts(snap, "t")
		if okCount != 5 || errCount != 0 {
			t.Fatalf("expected 5 success / 0 error (no double count), got ok=%d err=%d", okCount, errCount)
		}
	})

	t.Run("with handler isolates single oversized message and other errors", func(t *testing.T) {
		var errVals []error
		h := &recordingSinkHandler{
			onErrFn: func(ctx *gKafka.SinkResponseHandlerContext) {
				errVals = append(errVals, ctx.Err)
			},
		}
		var delivered []string
		otherErr := errors.New("partition failure")
		fw := &fakeMessageWriter{
			writeFn: func(_ context.Context, msgs []kafka.Message) error {
				if len(msgs) == 5 {
					delivered = append(delivered, string(msgs[0].Key))
					return kafka.WriteErrors{
						nil,
						otherErr,
						kafka.MessageSizeTooLarge,
						kafka.MessageSizeTooLarge,
						kafka.MessageSizeTooLarge,
					}
				}
				for _, m := range msgs {
					if string(m.Key) == "big" {
						errs := make(kafka.WriteErrors, len(msgs))
						for i := range errs {
							errs[i] = kafka.MessageSizeTooLarge
						}
						return errs
					}
				}
				for _, m := range msgs {
					delivered = append(delivered, string(m.Key))
				}
				return nil
			},
		}
		b := newBatch(time.Second, nil, 100, 1024*1024, 1, nil, h)
		b.writerOverride = fw
		defer b.Close()

		input := []kafka.Message{
			{Topic: "t", Key: []byte("ok0")},
			{Topic: "t", Key: []byte("other")},
			{Topic: "t", Key: []byte("ok1")},
			{Topic: "t", Key: []byte("big")},
			{Topic: "t", Key: []byte("ok2")},
		}
		b.ProcessBatch(len(input), func(i int) (time.Time, []kafka.Message) {
			return time.Now(), []kafka.Message{input[i]}
		}, nil, nil)

		if !slices.Equal(delivered, []string{"ok0", "ok1", "ok2"}) {
			t.Fatalf("unexpected delivered messages: %v", delivered)
		}
		if len(h.successes) != 3 || len(h.errors) != 2 {
			t.Fatalf("expected 3 successes and 2 errors, got ok=%d err=%d", len(h.successes), len(h.errors))
		}
		if !slices.Equal(h.errors, []string{"other", "big"}) {
			t.Fatalf("unexpected error keys: %v", h.errors)
		}
		if len(errVals) != 2 || !errors.Is(errVals[0], otherErr) || !errors.Is(errVals[1], kafka.MessageSizeTooLarge) {
			t.Fatalf("unexpected error values: %v", errVals)
		}
		snap := b.SnapshotMetrics()
		okCount, errCount := topicCounts(snap, "t")
		if okCount != 3 || errCount != 2 {
			t.Fatalf("unexpected metrics: ok=%d err=%d", okCount, errCount)
		}
	})

	t.Run("no handler panics on mixed fatal error or unsplit single oversized message", func(t *testing.T) {
		var mixedCalls atomic.Int32
		fwMixed := &fakeMessageWriter{
			writeFn: func(_ context.Context, _ []kafka.Message) error {
				mixedCalls.Add(1)
				return kafka.WriteErrors{kafka.MessageSizeTooLarge, kafka.MessageSizeTooLarge, errors.New("fatal")}
			},
		}
		bMixed := newBatch(time.Second, nil, 100, 1024*1024, 1, nil, nil)
		bMixed.writerOverride = fwMixed
		defer bMixed.Close()
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("expected panic on mixed fatal WriteErrors without handler")
				}
			}()
			bMixed.ProcessBatch(3, func(i int) (time.Time, []kafka.Message) {
				return time.Now(), []kafka.Message{{Topic: "t", Key: []byte(fmt.Sprintf("k%d", i))}}
			}, nil, nil)
		}()
		if got := mixedCalls.Load(); got != 1 {
			t.Fatalf("expected immediate panic without retry on mixed fatal error, got %d calls", got)
		}

		var singleCalls atomic.Int32
		fwSingle := &fakeMessageWriter{
			writeFn: func(_ context.Context, msgs []kafka.Message) error {
				singleCalls.Add(1)
				errs := make(kafka.WriteErrors, len(msgs))
				for i := range errs {
					errs[i] = kafka.MessageSizeTooLarge
				}
				return errs
			},
		}
		bSingle := newBatch(time.Second, nil, 100, 1024*1024, 1, nil, nil)
		bSingle.writerOverride = fwSingle
		defer bSingle.Close()
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("expected panic once single message still returns MessageSizeTooLarge")
				}
			}()
			bSingle.ProcessBatch(2, func(i int) (time.Time, []kafka.Message) {
				return time.Now(), []kafka.Message{{Topic: "t", Key: []byte(fmt.Sprintf("k%d", i))}}
			}, nil, nil)
		}()
		if got := singleCalls.Load(); got != 2 {
			t.Fatalf("expected split attempt then panic on first single message, got %d calls", got)
		}
	})

	t.Run("bare MessageSizeTooLarge bisects in order", func(t *testing.T) {
		h := &recordingSinkHandler{}
		var delivered []string
		fw := &fakeMessageWriter{
			writeFn: func(_ context.Context, msgs []kafka.Message) error {
				if len(msgs) > 1 {
					return kafka.MessageSizeTooLarge
				}
				if string(msgs[0].Key) == "huge" {
					return kafka.MessageSizeTooLarge
				}
				delivered = append(delivered, string(msgs[0].Key))
				return nil
			},
		}
		b := newBatch(time.Second, nil, 100, 1024*1024, 1, nil, h)
		b.writerOverride = fw
		defer b.Close()

		keys := []string{"a", "huge", "b"}
		b.ProcessBatch(len(keys), func(i int) (time.Time, []kafka.Message) {
			return time.Now(), []kafka.Message{{Topic: "t", Key: []byte(keys[i])}}
		}, nil, nil)

		if !slices.Equal(delivered, []string{"a", "b"}) {
			t.Fatalf("unexpected delivered order: %v", delivered)
		}
		if !slices.Equal(h.errors, []string{"huge"}) {
			t.Fatalf("expected only 'huge' in OnError, got %v", h.errors)
		}
	})
}

func TestBatchExplicitCloseNilGuardsAndMetricsOverflow(t *testing.T) {
	// Nil *Batch receiver safety across all control/query methods.
	var nilBatch *Batch
	nilBatch.SetStopping(true)
	nilBatch.MarkShuttingDown()
	nilBatch.SetForceCommit(true)
	nilBatch.MarkExplicitClose()
	nilBatch.Drain()
	nilBatch.PrepareEndRebalancing()
	if nilBatch.DrainErr() != nil || nilBatch.TakeFatalErr() != nil || nilBatch.hasFatalErr() {
		t.Fatal("expected nil/false from nil *Batch error accessors")
	}
	if (&Batch{}).requestContext() == nil {
		t.Fatal("expected non-nil fallback context from zero *Batch")
	}
	_ = nilBatch.SnapshotMetrics()

	// MarkExplicitClose classifies os.ErrDeadlineExceeded and net.ErrClosed as shutdown cancellations.
	b := newBatch(time.Second, nil, 2, 1024, 1, nil, nil)
	if b.isShutdownCancellation(os.ErrDeadlineExceeded) {
		t.Fatal("expected DeadlineExceeded NOT treated as shutdown before explicit close")
	}
	b.MarkExplicitClose()
	if !b.isShutdownCancellation(os.ErrDeadlineExceeded) || !b.isShutdownCancellation(net.ErrClosed) {
		t.Fatal("expected DeadlineExceeded/ErrClosed treated as shutdown after MarkExplicitClose")
	}
	if !b.isShutdownPanicVal(errShutdownCanceled) || b.isShutdownPanicVal("other") {
		t.Fatal("unexpected isShutdownPanicVal classification")
	}
	// activeWriter returns nil for typed-nil *kafka.Writer and non-nil when set.
	b.writerOverride = nil
	b.Writer = nil
	if b.activeWriter() != nil {
		t.Fatal("expected nil activeWriter for nil *kafka.Writer")
	}
	b.Writer = &kafka.Writer{Addr: kafka.TCP("127.0.0.1:1")}
	if b.activeWriter() == nil {
		t.Fatal("expected non-nil activeWriter when Writer set")
	}
	b.Close()

	// AddMessages empty-slice ack paths (empty buffer vs non-empty buffer) and batchLimit chunking.
	var acks atomic.Int32
	fw := &fakeMessageWriter{}
	bAdd := newBatch(time.Second, nil, 2, 1024*1024, 1, nil, nil)
	bAdd.writerOverride = fw
	bAdd.AddMessages(&models.ListenerContext{Ack: func() { acks.Add(1) }}, nil, time.Now(), true)
	if acks.Load() != 1 {
		t.Fatalf("expected immediate ack for empty slice on empty buffer, got %d", acks.Load())
	}
	bAdd.AddMessages(nil, []kafka.Message{{Topic: "t", Key: []byte("k1")}}, time.Now(), false)
	bAdd.AddMessages(&models.ListenerContext{Ack: func() { acks.Add(1) }}, nil, time.Now(), true)
	if acks.Load() != 1 {
		t.Fatalf("expected deferred ack for empty slice on non-empty buffer, got %d", acks.Load())
	}
	bAdd.FlushMessages()
	if acks.Load() != 2 {
		t.Fatalf("expected deferred ack flushed, got %d", acks.Load())
	}
	// While rebalancing, AddMessages and ProcessBatch are ignored cleanly.
	bAdd.isDcpRebalancing = true
	bAdd.AddMessages(nil, []kafka.Message{{Topic: "t", Key: []byte("skip")}}, time.Now(), true)
	bAdd.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
		return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("skip")}}
	}, nil, nil)
	bAdd.isDcpRebalancing = false

	// flushLocked suppresses panic when suppressPanic=true and latches syncFatal.
	bAdd.writerOverride = &fakeMessageWriter{
		writeFn: func(_ context.Context, _ []kafka.Message) error { return errors.New("write err") },
	}
	bAdd.flushLock.Lock()
	bAdd.messages = []kafka.Message{{Topic: "t", Key: []byte("k")}}
	bAdd.currentMessageBytes = totalSizeOfMessages(bAdd.messages)
	bAdd.flushLocked(true)
	bAdd.flushLock.Unlock()
	if !bAdd.hasFatalErr() {
		t.Fatal("expected syncFatal latched after flushLocked(true)")
	}
	// Further AddMessages calls observe latched syncFatal and panic when not stopping.
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected AddMessages to panic on latched syncFatal")
			}
		}()
		bAdd.AddMessages(nil, []kafka.Message{{Topic: "t", Key: []byte("k2")}}, time.Now(), true)
	}()
	bAdd.Close()

	// Topic metric cardinality cap (>1000 unique topics overflows to "__other__") and future-timestamp latency clamp.
	bMet := newBatch(time.Second, nil, 10, 1024, 1, nil, nil)
	defer bMet.Close()
	counts := make(map[string]int64, 1005)
	for i := range 1005 {
		counts[fmt.Sprintf("topic-%d", i)] = 1
	}
	bMet.recordBatchTopicOutcomes(nil, true)
	bMet.recordProcessLatency(time.Time{})
	bMet.recordBatchTopicOutcomes(counts, true)
	bMet.recordTopicOutcome("topic-extra", true)
	bMet.recordBatchTopicOutcomes(counts, false)
	bMet.recordTopicOutcome("topic-extra-err", false)
	bMet.recordProcessLatency(time.Now().Add(time.Minute)) // clamped to 0
	snap := bMet.SnapshotMetrics()
	if snap.KafkaConnectorLatencyMs != 0 {
		t.Fatalf("expected negative latency clamped to 0, got %d", snap.KafkaConnectorLatencyMs)
	}
	otherOK, otherErr := topicCounts(snap, overflowTopicLabel)
	if otherOK != 6 || otherErr != 6 {
		t.Fatalf("expected __other__ counts ok=6 err=6, got ok=%d err=%d", otherOK, otherErr)
	}
}

func TestAcquireWriterExclusivePoolAndClose(t *testing.T) {
	primary := &kafka.Writer{Addr: kafka.TCP("127.0.0.1:1")}
	var created atomic.Int32
	b := newBatch(time.Second, primary, 10, 1024, 4, nil, nil)
	b.writerFactory = func() *kafka.Writer {
		created.Add(1)
		return &kafka.Writer{Addr: kafka.TCP("127.0.0.1:1")}
	}

	w1, rel1 := b.acquireWriter()
	w2, rel2 := b.acquireWriter()
	w3, rel3 := b.acquireWriter()
	if w1 != primary || w2 == nil || w3 == nil || w1 == w2 || w2 == w3 || w1 == w3 {
		t.Fatalf("expected 3 distinct writers across concurrent slots")
	}
	if created.Load() != 2 {
		t.Fatalf("expected 2 lazily created extra writers, got %d", created.Load())
	}

	// Releasing and re-acquiring reuses pooled writers without creating more.
	rel2()
	rel1()
	w1Again, rel1Again := b.acquireWriter()
	w2Again, rel2Again := b.acquireWriter()
	if w1Again != primary || w2Again != w2 || created.Load() != 2 {
		t.Fatalf("expected writer reuse, created=%d", created.Load())
	}
	rel1Again()
	rel2Again()
	rel3()

	if err := b.closeWriter(); err != nil {
		t.Fatalf("closeWriter failed: %v", err)
	}
	if closedW, _ := b.acquireWriter(); closedW != nil {
		t.Fatalf("expected nil writer after closeWriter")
	}
	b.Close()
}

type fakeHandlerInitClient struct {
	gKafka.Client
	canceled atomic.Bool
}

func (*fakeHandlerInitClient) Producer(_ func(messages []kafka.Message, err error)) *kafka.Writer {
	return &kafka.Writer{Addr: kafka.TCP("127.0.0.1:1"), BatchSize: 500}
}

func (f *fakeHandlerInitClient) CancelDial() {
	f.canceled.Store(true)
}

type captureInitHandler struct {
	writer *kafka.Writer
}

func (h *captureInitHandler) OnInit(ctx *gKafka.SinkResponseHandlerInitContext) {
	h.writer = ctx.Writer
}
func (*captureInitHandler) OnSuccess(*gKafka.SinkResponseHandlerContext) {}
func (*captureInitHandler) OnError(*gKafka.SinkResponseHandlerContext)   {}

func TestDedicatedHandlerWriterCancelDialSplitOrderingAndPartialStats(t *testing.T) {
	cfg := &config.Connector{Kafka: config.Kafka{Brokers: []string{"127.0.0.1:1"}}}
	cfg.ApplyDefaults()
	fc := &fakeHandlerInitClient{}
	handler := &captureInitHandler{}
	p, err := NewProducer(fc, cfg, nil, handler, nil)
	if err != nil {
		t.Fatal(err)
	}
	if handler.writer == nil || handler.writer == p.ProducerBatch.Writer || handler.writer.BatchSize != 1 {
		t.Fatalf("expected dedicated handler writer with BatchSize=1, got %v (same=%v)", handler.writer, handler.writer == p.ProducerBatch.Writer)
	}
	p.Cancel()
	if !fc.canceled.Load() {
		t.Fatal("expected Cancel to invoke CancelDial on kafka client")
	}
	_ = p.Close()

	// trySplitWriteErrors must refuse splitting when a later record for the same (topic, key) succeeded.
	b := newBatch(time.Second, nil, 10, 1024, 1, nil, nil)
	msgs := []kafka.Message{
		{Topic: "orders", Key: []byte("k1"), Value: []byte("old")},
		{Topic: "orders", Key: []byte("k2"), Value: []byte("other")},
		{Topic: "orders", Key: []byte("k1"), Value: []byte("new")},
	}
	wErrs := kafka.WriteErrors{kafka.MessageSizeTooLarge, kafka.MessageSizeTooLarge, nil}
	if _, handled := b.trySplitWriteErrors(context.Background(), msgs, wErrs); handled {
		t.Fatal("expected trySplitWriteErrors to refuse splitting stale key before newer succeeded key")
	}

	// Partial WriteErrors without sinkResponseHandler tallies succeeded and failed records separately.
	b.writerOverride = &fakeMessageWriter{
		writeFn: func(_ context.Context, _ []kafka.Message) error {
			return kafka.WriteErrors{nil, errors.New("boom")}
		},
	}
	func() {
		defer func() { _ = recover() }()
		b.executeMessages([]kafka.Message{
			{Topic: "orders", Key: []byte("a")},
			{Topic: "orders", Key: []byte("b")},
		}, 0, time.Time{})
	}()
	snap := b.SnapshotMetrics()
	var okCnt, errCnt int64
	for _, m := range snap.Messages {
		if m.Topic == "orders" && m.Result == "success" {
			okCnt = m.Count
		}
		if m.Topic == "orders" && m.Result == "error" {
			errCnt = m.Count
		}
	}
	if okCnt != 1 || errCnt != 1 {
		t.Fatalf("expected partial WriteErrors ok=1 err=1, got ok=%d err=%d", okCnt, errCnt)
	}
	b.Close()

	// rotateFullSlot panic during submit must NOT double-recycle the same *batchSlot.
	bp := newBatch(time.Second, nil, 1, 1024, 2, nil, nil)
	bp.pipeline.mu.Lock()
	bp.pipeline.fatalErr = errors.New("prior async fatal")
	bp.pipeline.mu.Unlock()
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic from preexisting fatalErr during slot rotation")
			}
		}()
		bp.pipeline.mu.Lock()
		bp.pipeline.fatalErr = nil
		bp.pipeline.mu.Unlock()
		bp.ProcessBatch(2, func(i int) (time.Time, []kafka.Message) {
			if i == 1 {
				bp.pipeline.mu.Lock()
				bp.pipeline.fatalErr = errors.New("async fatal before rotate")
				bp.pipeline.mu.Unlock()
			}
			return time.Now(), []kafka.Message{{Topic: "t", Key: []byte(fmt.Sprintf("k-%d", i))}}
		}, nil, nil)
	}()
	bp.pipeline.mu.Lock()
	seen := make(map[*batchSlot]bool, len(bp.pipeline.freeSlots))
	for _, s := range bp.pipeline.freeSlots {
		if seen[s] {
			bp.pipeline.mu.Unlock()
			t.Fatal("detected duplicate *batchSlot in freeSlots after rotateFullSlot panic")
		}
		seen[s] = true
	}
	bp.pipeline.mu.Unlock()
	bp.Close()
}

func TestCheckpointCommitModesAutoAndManual(t *testing.T) {
	for _, tc := range []struct {
		name       string
		cpType     string
		wantManual bool
	}{
		{name: "default empty is auto", cpType: "", wantManual: false},
		{name: "explicit auto", cpType: "auto", wantManual: false},
		{name: "trimmed uppercase auto", cpType: " AUTO ", wantManual: false},
		{name: "explicit manual", cpType: "manual", wantManual: true},
		{name: "trimmed mixed-case manual", cpType: " Manual ", wantManual: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, conc := range []int{1, 2} {
				var defaultCommits, batchCommits, acks atomic.Int32
				var writeDone atomic.Bool
				cfg := &config.Connector{
					Dcp: dcpConfig.Dcp{
						Checkpoint: dcpConfig.Checkpoint{Type: tc.cpType},
					},
					Kafka: config.Kafka{
						Brokers:            []string{"127.0.0.1:1"},
						ProducerBatchSize:  4,
						ProducerBatchBytes: 1024,
						ConcurrentRequest:  conc,
					},
				}
				p, err := NewProducer(stubClient{}, cfg, func() { defaultCommits.Add(1) }, nil, nil)
				if err != nil {
					t.Fatalf("NewProducer: %v", err)
				}
				if p.ProducerBatch.manualCommit != tc.wantManual {
					t.Fatalf("conc=%d: expected manualCommit=%v, got %v", conc, tc.wantManual, p.ProducerBatch.manualCommit)
				}
				p.ProducerBatch.writerOverride = &fakeMessageWriter{
					writeFn: func(_ context.Context, _ []kafka.Message) error {
						writeDone.Store(true)
						return nil
					},
				}

				// Batch 1 with explicit commitFn; Batch 2 with nil commitFn (falls back to dcpCheckpointCommit in manual mode).
				p.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
					return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k1")}}
				}, func() { acks.Add(1) }, func() { batchCommits.Add(1) })
				p.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
					return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k2")}}
				}, func() { acks.Add(1) }, nil)
				p.Drain()

				// ForceCommit still drains synchronously in both auto and manual modes.
				writeDone.Store(false)
				p.SetForceCommit(true)
				p.ProcessBatch(1, func(int) (time.Time, []kafka.Message) {
					return time.Now(), []kafka.Message{{Topic: "t", Key: []byte("k3")}}
				}, func() { acks.Add(1) }, func() { batchCommits.Add(1) })
				if !writeDone.Load() || acks.Load() != 3 {
					t.Fatalf("conc=%d: expected synchronous drain under forceCommit, writeDone=%v acks=%d",
						conc, writeDone.Load(), acks.Load())
				}

				// Simulate pending uncommitted ack and verify FlushPendingCommit is a no-op in auto mode.
				p.ProducerBatch.hasUncommittedAcks.Store(true)
				p.FlushPendingCommit()
				_ = p.Close()

				if tc.wantManual {
					if batchCommits.Load() != 2 || defaultCommits.Load() != 2 {
						t.Fatalf("conc=%d manual: expected batchCommits=2 defaultCommits=2, got batch=%d default=%d",
							conc, batchCommits.Load(), defaultCommits.Load())
					}
				} else if batchCommits.Load() != 0 || defaultCommits.Load() != 0 {
					t.Fatalf("conc=%d auto: expected 0 commits, got batch=%d default=%d",
						conc, batchCommits.Load(), defaultCommits.Load())
				}
			}
		})
	}
}
