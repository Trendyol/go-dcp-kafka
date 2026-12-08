package producer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-kafka/config"
	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/Trendyol/go-dcp/models"
	"github.com/segmentio/kafka-go"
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
	nilProd.StartCommitLoop()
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
	singleSize := messageSize(msgA)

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
	b := newBatch(time.Second, 0, nil, 10, singleSize*2, 1, func() { committed.Add(1) }, nil)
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
	b := newBatch(20*time.Millisecond, 0, nil, 10, 1024, 1, func() { commits.Add(1) }, nil)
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
	if acked.Load() != 1 {
		t.Fatalf("expected ticker flush to deliver and ack message")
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
		b := newBatch(time.Second, 0, nil, 10, 1024*1024, 1, nil, sh)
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
		b := newBatch(time.Second, 0, nil, 10, 1024*1024, 1, nil, sh)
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
		b := newBatch(time.Second, 0, nil, 10, 1024, 1, nil, nil)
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

	t.Run("All-skipped batch still acks and commits", func(t *testing.T) {
		var acked, committed bool
		b := newBatch(time.Second, 0, nil, 10, 1024, 1, nil, nil)
		b.writerOverride = &fakeMessageWriter{}
		defer b.Close()

		b.ProcessBatch(3, func(int) (time.Time, []kafka.Message) {
			return time.Now(), nil
		}, func() { acked = true }, func() { committed = true })

		if !acked || !committed {
			t.Fatalf("expected ack and commit for filtered batch, got acked=%v committed=%v", acked, committed)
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
	b := newBatch(time.Second, 50*time.Millisecond, nil, 10, 1024, 1, nil, sh)
	b.shutdownDrainTimeout = 80 * time.Millisecond
	b.writerOverride = fw
	b.StartCommitLoop()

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
	commitDur := 25 * time.Millisecond
	cfg := &config.Connector{
		Kafka: config.Kafka{
			Brokers:                     []string{"127.0.0.1:1"},
			ProducerBatchSize:           4,
			ProducerBatchBytes:          1024,
			ProducerBatchTickerDuration: 25 * time.Millisecond,
			BatchCommitTickerDuration:   &commitDur,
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
	p.StartCommitLoop()
	var acked atomic.Int32
	p.Produce(&models.ListenerContext{Ack: func() { acked.Add(1) }}, time.Now(), []kafka.Message{{Topic: "t", Key: []byte("a")}}, true)
	p.Produce(&models.ListenerContext{Ack: func() { acked.Add(1) }}, time.Now(), nil, true) // queued behind buffered "a"
	p.ProducerBatch.FlushMessages()
	p.Produce(&models.ListenerContext{Ack: func() { acked.Add(1) }}, time.Now(), nil, true) // empty buffer -> immediate ack
	p.FlushPendingCommit()

	if acked.Load() != 3 || commits.Load() == 0 {
		t.Fatalf("expected 3 acks and >=1 commit, got acked=%d commits=%d", acked.Load(), commits.Load())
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
	b2 = newBatch(time.Second, 0, nil, 10, 1024, 1, nil, sh2)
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
	b = newBatch(time.Second, 0, nil, 10, 1024, 1, nil, sh)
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

	// WriteTimeout in non-explicit shutdown (e.g. finite mode MarkShuttingDown) must still latch as fatal.
	bTimeout := newBatch(time.Second, 0, nil, 10, 1024, 1, nil, nil)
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
		t.Fatal("expected DeadlineExceeded latched as fatal when not explicitly closed or canceled")
	}
	bTimeout.Close()

	// Latched syncFatal re-panics on subsequent processBatchSync once stopping is cleared.
	bRebal := newBatch(time.Second, 0, nil, 10, 1024, 1, nil, nil)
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
