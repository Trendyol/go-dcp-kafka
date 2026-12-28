package producer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/bits"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp-kafka/config"
	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/segmentio/kafka-go"
)

const (
	defaultShutdownDrainTimeout = 15 * time.Second

	// recordBatchV2HeaderBytes is the fixed Kafka RecordBatch v2 envelope header size
	// (baseOffset through numRecords).
	recordBatchV2HeaderBytes int64 = 61
	// maxVarInt64Bytes is the maximum zigzag varint width for timestampDelta (int64).
	maxVarInt64Bytes int64 = 10
	// maxVarInt32Bytes is the maximum zigzag varint width for offsetDelta (int32).
	maxVarInt32Bytes int64 = 5
)

var errShutdownCanceled = fmt.Errorf("kafka produce canceled during shutdown: %w", context.Canceled)

type messageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type Batch struct {
	latestEventTime            time.Time
	sinkResponseHandler        gKafka.SinkResponseHandler
	batchTicker                *time.Ticker
	Writer                     *kafka.Writer
	handlerWriter              *kafka.Writer
	writerOverride             messageWriter
	cancelDial                 func()
	dcpCheckpointCommit        func()
	metric                     *Metric
	pipeline                   *producerPipeline
	writerFactory              func() *kafka.Writer
	extraWriters               []*kafka.Writer
	idleExtraWriters           []*kafka.Writer
	writerPoolMu               sync.Mutex
	primaryWriterUsed          bool
	writersClosed              bool
	stopCh                     chan struct{}
	reqCtx                     context.Context
	reqCancel                  context.CancelFunc
	topicSuccessCounter        map[string]topicStat
	topicErrorCounter          map[string]topicStat
	messages                   []kafka.Message
	pendingAcks                []func()
	processLatencyHist         latencyHistogram
	batchProduceHist           latencyHistogram
	mapperDurationHist         latencyHistogram
	currentMessageBytes        int64
	lastBatchSize              int64
	lastBatchByteSize          int64
	batchTickerDuration        time.Duration
	shutdownDrainTimeout       time.Duration
	batchLimit                 int
	batchBytes                 int64
	concurrentRequest          int
	batchInFlight              atomic.Int64
	lastProduceTimeUnixNano    atomic.Int64
	batchRequestSuccessTotal   atomic.Uint64
	batchRequestErrorTotal     atomic.Uint64
	batchSplitTotal            atomic.Uint64
	batchFlushSizeTotal        atomic.Uint64
	batchFlushBytesTotal       atomic.Uint64
	batchFlushBatchEndTotal    atomic.Uint64
	batchFlushTickerTotal      atomic.Uint64
	batchFlushShutdownTotal    atomic.Uint64
	errMessageTooLargeTotal    atomic.Uint64
	errTimeoutTotal            atomic.Uint64
	errAuthorizationTotal      atomic.Uint64
	errLeaderNotAvailableTotal atomic.Uint64
	errCanceledTotal           atomic.Uint64
	errOtherTotal              atomic.Uint64
	eventSkippedTotal          atomic.Uint64
	messageSkippedTotal        atomic.Uint64
	flushLock                  sync.Mutex
	commitMu                   sync.Mutex
	loopMu                     sync.Mutex
	loopsWG                    sync.WaitGroup
	metricMu                   sync.Mutex
	syncFatalMu                sync.Mutex
	syncFatal                  any
	closeOnce                  sync.Once
	writerCloseOnce            sync.Once
	writerCloseErr             error
	hasUncommittedAcks         atomic.Bool
	batchLoopRunning           atomic.Bool
	forceCommit                atomic.Bool
	stopping                   atomic.Bool
	shuttingDown               atomic.Bool
	explicitClose              atomic.Bool
	syncCanceled               atomic.Bool
	closing                    atomic.Bool
	manualCommit               bool
	finiteMode                 bool
	isDcpRebalancing           bool
}

func newBatch(
	batchTime time.Duration,
	writer *kafka.Writer,
	batchLimit int,
	batchBytes int64,
	concurrentRequest int,
	dcpCheckpointCommit func(),
	sinkResponseHandler gKafka.SinkResponseHandler,
) *Batch {
	reqCtx, reqCancel := context.WithCancel(context.Background())
	initialCap := max(batchLimit, 0)
	b := &Batch{
		batchTickerDuration:  batchTime,
		shutdownDrainTimeout: defaultShutdownDrainTimeout,
		stopCh:               make(chan struct{}),
		reqCtx:               reqCtx,
		reqCancel:            reqCancel,
		metric:               &Metric{},
		topicSuccessCounter:  make(map[string]topicStat),
		topicErrorCounter:    make(map[string]topicStat),
		messages:             make([]kafka.Message, 0, initialCap),
		Writer:               writer,
		batchLimit:           batchLimit,
		batchBytes:           batchBytes,
		concurrentRequest:    max(concurrentRequest, 1),
		dcpCheckpointCommit:  dcpCheckpointCommit,
		sinkResponseHandler:  sinkResponseHandler,
	}
	if b.concurrentRequest > 1 {
		b.pipeline = newProducerPipeline(b.concurrentRequest, b.batchLimit)
	}
	return b
}

func (b *Batch) activeWriter() messageWriter {
	if b.writerOverride != nil {
		return b.writerOverride
	}
	if b.Writer == nil {
		return nil
	}
	return b.Writer
}

// acquireWriter returns a messageWriter for exclusive use by a single in-flight
// WriteMessages call. Giving each concurrent pipeline slot its own *kafka.Writer
// (sharing the same kafka.Transport connection pool and metadata cache) prevents
// kafka-go's partitionWriter from coalescing concurrent pre-sized batches into a
// single RecordBatch exceeding producerBatchBytes / broker message.max.bytes.
func (b *Batch) acquireWriter() (messageWriter, func()) {
	if b.writerOverride != nil {
		return b.writerOverride, nil
	}
	if b.Writer == nil {
		return nil, nil
	}
	if b.concurrentRequest <= 1 || b.writerFactory == nil {
		return b.Writer, nil
	}

	b.writerPoolMu.Lock()
	if b.writersClosed {
		b.writerPoolMu.Unlock()
		return nil, nil
	}
	if !b.primaryWriterUsed {
		b.primaryWriterUsed = true
		w := b.Writer
		b.writerPoolMu.Unlock()
		return w, func() {
			b.writerPoolMu.Lock()
			b.primaryWriterUsed = false
			b.writerPoolMu.Unlock()
		}
	}
	if n := len(b.idleExtraWriters); n > 0 {
		w := b.idleExtraWriters[n-1]
		b.idleExtraWriters[n-1] = nil
		b.idleExtraWriters = b.idleExtraWriters[:n-1]
		b.writerPoolMu.Unlock()
		return w, func() {
			b.writerPoolMu.Lock()
			if !b.writersClosed {
				b.idleExtraWriters = append(b.idleExtraWriters, w)
			}
			b.writerPoolMu.Unlock()
		}
	}
	b.writerPoolMu.Unlock()

	w := b.writerFactory()
	if w == nil {
		return nil, nil
	}
	b.writerPoolMu.Lock()
	if b.writersClosed {
		b.writerPoolMu.Unlock()
		_ = w.Close()
		return nil, nil
	}
	b.extraWriters = append(b.extraWriters, w)
	b.writerPoolMu.Unlock()
	return w, func() {
		b.writerPoolMu.Lock()
		if !b.writersClosed {
			b.idleExtraWriters = append(b.idleExtraWriters, w)
		}
		b.writerPoolMu.Unlock()
	}
}

func (b *Batch) writerPoolSize() int64 {
	if b.writerOverride != nil {
		return 1
	}
	b.writerPoolMu.Lock()
	defer b.writerPoolMu.Unlock()
	if b.writersClosed || b.Writer == nil {
		return 0
	}
	return 1 + int64(len(b.extraWriters))
}

func (b *Batch) requestContext() context.Context {
	if b.reqCtx != nil {
		return b.reqCtx
	}
	return context.Background()
}

func (b *Batch) isClosed() bool {
	if b.closing.Load() {
		return true
	}
	if b.stopCh != nil {
		select {
		case <-b.stopCh:
			return true
		default:
		}
	}
	return false
}

// IsClosed reports whether Cancel or Close has been initiated on this Batch.
func (b *Batch) IsClosed() bool {
	return b == nil || b.isClosed()
}

// SetStopping toggles graceful stream-stop mode so straggler flushes do not
// panic inside go-dcp teardown; non-cancellation fatal errors remain latched
// for retrieval via TakeFatalErr.
func (b *Batch) SetStopping(stopping bool) {
	if b == nil {
		return
	}
	b.stopping.Store(stopping)
}

// MarkShuttingDown permanently latches shutdown mode so concurrent stream-start
// or rebalance-end hooks cannot clear stopping or forceCommit during teardown.
func (b *Batch) MarkShuttingDown() {
	if b == nil {
		return
	}
	b.shuttingDown.Store(true)
	b.stopping.Store(true)
	b.forceCommit.Store(true)
}

// IsShuttingDown reports whether permanent shutdown mode has been latched.
func (b *Batch) IsShuttingDown() bool {
	return b != nil && b.shuttingDown.Load()
}

// IsStopping reports whether the stream is in graceful stop or shutdown mode.
func (b *Batch) IsStopping() bool {
	return b != nil && (b.stopping.Load() || b.shuttingDown.Load())
}

func (b *Batch) isStopping() bool {
	return b.stopping.Load() || b.shuttingDown.Load()
}

// SetForceCommit switches pipelined batch processing to drain synchronously so
// in-flight writes and offset acknowledgments complete before returning
// (used during rebalance and shutdown).
func (b *Batch) SetForceCommit(force bool) {
	if b == nil {
		return
	}
	b.forceCommit.Store(force)
}

func (b *Batch) isForceCommit() bool {
	return b.forceCommit.Load() || b.shuttingDown.Load()
}

// MarkExplicitClose marks that the caller explicitly called Connector.Close()
// (distinguishing graceful teardown from finite-mode stream completion so genuine
// final-flush write timeouts in finite mode still surface as fatal errors).
func (b *Batch) MarkExplicitClose() {
	if b == nil {
		return
	}
	b.explicitClose.Store(true)
	b.MarkShuttingDown()
}

func (b *Batch) isSingleShutdownErr(err error) bool {
	if errors.Is(err, context.Canceled) && (b.closing.Load() || b.shuttingDown.Load()) {
		return true
	}
	if b.closing.Load() || b.explicitClose.Load() || (b.shuttingDown.Load() && !b.finiteMode) {
		return errors.Is(err, context.DeadlineExceeded) ||
			errors.Is(err, os.ErrDeadlineExceeded) ||
			errors.Is(err, net.ErrClosed)
	}
	return false
}

func (b *Batch) isShutdownCancellation(err error) bool {
	if b.requestContext().Err() != nil {
		return true
	}
	var writeErrors kafka.WriteErrors
	if errors.As(err, &writeErrors) && len(writeErrors) > 0 {
		sawErr := false
		for _, we := range writeErrors {
			if we == nil {
				continue
			}
			sawErr = true
			if !b.isSingleShutdownErr(we) {
				return false
			}
		}
		return sawErr
	}
	return b.isSingleShutdownErr(err)
}

func (b *Batch) isShutdownPanicVal(v any) bool {
	err, ok := v.(error)
	if !ok {
		return false
	}
	return errors.Is(err, errShutdownCanceled) || b.isShutdownCancellation(err)
}

func (b *Batch) recordSyncFatal(val any) {
	if val == nil {
		return
	}
	b.syncFatalMu.Lock()
	if b.syncFatal == nil {
		b.syncFatal = val
	}
	b.syncFatalMu.Unlock()
}

func (b *Batch) peekSyncFatal() any {
	b.syncFatalMu.Lock()
	sf := b.syncFatal
	b.syncFatalMu.Unlock()
	return sf
}

func (b *Batch) takeSyncFatal() any {
	b.syncFatalMu.Lock()
	sf := b.syncFatal
	b.syncFatal = nil
	b.syncFatalMu.Unlock()
	return sf
}

func (b *Batch) checkSyncFatalOrHalted() bool {
	if sf := b.peekSyncFatal(); sf != nil {
		if !b.isStopping() && !b.isClosed() {
			if taken := b.takeSyncFatal(); taken != nil {
				panic(taken)
			}
			panic(sf)
		}
		return true
	}
	return b.isClosed() || b.syncCanceled.Load()
}

func (b *Batch) isSyncHalted() bool {
	return b.isClosed() || b.syncCanceled.Load() || b.peekSyncFatal() != nil
}

func (b *Batch) hasFatalErr() bool {
	if b == nil {
		return false
	}
	if b.peekSyncFatal() != nil {
		return true
	}
	return b.pipeline != nil && b.pipeline.hasFatal()
}

func (b *Batch) wasCanceled() bool {
	if b.syncCanceled.Load() {
		return true
	}
	return b.pipeline != nil && b.pipeline.wasCanceled()
}

// TakeFatalErr returns and clears any latched fatal error captured during
// async execution or suppressed during graceful stream stop.
func (b *Batch) TakeFatalErr() any {
	if b == nil {
		return nil
	}
	sf := b.takeSyncFatal()
	var pf any
	if b.pipeline != nil {
		pf = b.pipeline.takeFatal()
	}
	if sf != nil {
		return sf
	}
	return pf
}

// Cancel aborts any in-flight Kafka WriteMessages calls and wakes blocked pipeline waiters.
func (b *Batch) Cancel() {
	if b == nil {
		return
	}
	b.closing.Store(true)
	if b.reqCancel != nil {
		b.reqCancel()
	}
	if b.pipeline != nil {
		b.pipeline.wake()
	}
	if b.cancelDial != nil {
		b.cancelDial()
	}
}

func (b *Batch) closeStopCh() {
	if b.stopCh == nil {
		return
	}
	select {
	case <-b.stopCh:
	default:
		close(b.stopCh)
	}
}

func (b *Batch) StartBatchTicker() {
	if b == nil || b.batchTickerDuration <= 0 {
		return
	}
	b.loopMu.Lock()
	if b.isClosed() || b.batchLoopRunning.Load() {
		b.loopMu.Unlock()
		return
	}
	ticker := time.NewTicker(b.batchTickerDuration)
	b.batchTicker = ticker
	b.batchLoopRunning.Store(true)
	b.loopsWG.Add(1)
	stopCh := b.stopCh
	b.loopMu.Unlock()

	go func() {
		defer func() {
			ticker.Stop()
			b.batchLoopRunning.Store(false)
			b.loopsWG.Done()
		}()
		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				b.FlushMessages()
			}
		}
	}()
}

func (b *Batch) commitAfterAck(commitFn func()) {
	if !b.manualCommit {
		return
	}
	b.hasUncommittedAcks.Store(true)
	b.runCommit(commitFn)
}

// FlushPendingCommit persists the latest acknowledged checkpoints in manual
// checkpoint mode if any new acks occurred since the previous commit and no
// fatal error has been latched. In auto checkpoint mode it is a no-op because
// go-dcp manages checkpoint saves.
func (b *Batch) FlushPendingCommit() {
	if b == nil || !b.manualCommit || b.hasFatalErr() || b.wasCanceled() {
		return
	}
	if !b.hasUncommittedAcks.Load() {
		return
	}
	b.runCommit(b.dcpCheckpointCommit)
}

func (b *Batch) runCommit(commitFn func()) {
	if !b.manualCommit {
		return
	}
	fn := commitFn
	if fn == nil {
		fn = b.dcpCheckpointCommit
	}
	if fn == nil {
		return
	}
	b.commitMu.Lock()
	defer b.commitMu.Unlock()
	if b.hasFatalErr() || b.wasCanceled() {
		return
	}
	if !b.hasUncommittedAcks.Swap(false) {
		return
	}
	fn()
}

// Drain waits for all in-flight pipelined produce requests and acks to finish,
// re-panicking any latched fatal error.
func (b *Batch) Drain() {
	if b == nil {
		return
	}
	if b.pipeline != nil {
		b.pipeline.drain(true)
	}
	if sf := b.takeSyncFatal(); sf != nil {
		panic(sf)
	}
}

// DrainErr waits for all in-flight pipelined produce requests and acks to finish
// without panicking, keeping any fatal error latched for TakeFatalErr.
func (b *Batch) DrainErr() any {
	if b == nil {
		return nil
	}
	var pf any
	if b.pipeline != nil {
		pf = b.pipeline.drain(false)
	}
	if sf := b.peekSyncFatal(); sf != nil {
		return sf
	}
	return pf
}

func (b *Batch) Close() {
	if b == nil {
		return
	}
	b.closeOnce.Do(func() {
		b.MarkShuttingDown()

		// Arm bounded shutdown drain timer BEFORE acquiring flushLock so a blocked
		// WriteMessages call when Kafka is unreachable cannot hang teardown forever.
		drainTimeout := b.shutdownDrainTimeout
		if drainTimeout <= 0 {
			drainTimeout = defaultShutdownDrainTimeout
		}
		timer := time.AfterFunc(drainTimeout, b.Cancel)
		defer timer.Stop()

		b.loopMu.Lock()
		b.closeStopCh()
		if b.batchTicker != nil {
			b.batchTicker.Stop()
		}
		b.loopMu.Unlock()
		if b.pipeline != nil {
			b.pipeline.wake()
		}

		// Flush any buffered legacy messages before shutting down.
		b.flushLock.Lock()
		if len(b.messages) > 0 && !b.isDcpRebalancing && !b.syncCanceled.Load() && b.peekSyncFatal() == nil {
			b.recordFlushReason(flushReasonShutdown)
			b.flushLocked(true)
		}
		b.clearBufferLocked()
		b.flushLock.Unlock()

		b.DrainErr()
		b.FlushPendingCommit()

		b.loopsWG.Wait()
		b.Cancel()
	})
}

func (b *Batch) closeWriter() error {
	if b == nil {
		return nil
	}
	b.writerCloseOnce.Do(func() {
		b.writerPoolMu.Lock()
		b.writersClosed = true
		extras := b.extraWriters
		b.extraWriters = nil
		b.idleExtraWriters = nil
		hw := b.handlerWriter
		b.writerPoolMu.Unlock()

		toClose := make([]messageWriter, 0, len(extras)+2)
		if w := b.activeWriter(); w != nil {
			toClose = append(toClose, w)
		}
		if hw != nil && hw != b.Writer {
			toClose = append(toClose, hw)
		}
		for _, ew := range extras {
			if ew != nil {
				toClose = append(toClose, ew)
			}
		}

		var errMu sync.Mutex
		var wg sync.WaitGroup
		for _, w := range toClose {
			wg.Add(1)
			go func(cw messageWriter) {
				defer wg.Done()
				if err := cw.Close(); err != nil {
					errMu.Lock()
					if b.writerCloseErr == nil {
						b.writerCloseErr = err
					}
					errMu.Unlock()
				}
			}(w)
		}
		wg.Wait()
	})
	return b.writerCloseErr
}

// PrepareStartRebalancing enters rebalancing mode and drops un-acknowledged
// buffered messages in legacy mode (they will replay from the last checkpoint).
func (b *Batch) PrepareStartRebalancing() {
	if b == nil {
		return
	}
	b.flushLock.Lock()
	defer b.flushLock.Unlock()

	b.isDcpRebalancing = true
	b.clearBufferLocked()
}

func (b *Batch) PrepareEndRebalancing() {
	if b == nil {
		return
	}
	b.flushLock.Lock()
	defer b.flushLock.Unlock()

	b.isDcpRebalancing = false
}

func (b *Batch) clearBufferLocked() {
	maxCap := maxRetainedSliceCap(b.batchLimit)
	if cap(b.messages) > maxCap {
		b.messages = make([]kafka.Message, 0, max(b.batchLimit, 0))
	} else {
		clear(b.messages)
		b.messages = b.messages[:0]
	}
	if cap(b.pendingAcks) > maxRetainedPendingAcks {
		b.pendingAcks = nil
	} else {
		clear(b.pendingAcks)
		b.pendingAcks = b.pendingAcks[:0]
	}
	b.currentMessageBytes = 0
	b.latestEventTime = time.Time{}
}

func (b *Batch) preAppendLimitReason(count int, currentBytes, addBytes int64) (flushReason, bool) {
	if b.batchLimit > 0 && count+1 > b.batchLimit {
		return flushReasonSize, true
	}
	if b.batchBytes > 0 && nextBatchBytes(currentBytes, addBytes) > b.batchBytes {
		return flushReasonBytes, true
	}
	return 0, false
}

func (b *Batch) postAppendFlushReason(count int, totalBytes int64) (flushReason, bool) {
	if b.batchLimit > 0 && count >= b.batchLimit {
		return flushReasonSize, true
	}
	if b.batchBytes > 0 && totalBytes >= b.batchBytes {
		return flushReasonBytes, true
	}
	return 0, false
}

// AddMessages appends messages to the batch in legacy single-event mode,
// flushing pre-append whenever adding a message would exceed batchLimit or
// batchBytes, and deferring ctx.Ack() strictly until after Kafka write succeeds.
func (b *Batch) AddMessages(ctx *models.ListenerContext, messages []kafka.Message, eventTime time.Time, isLastChunk bool) {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()

	if b.isDcpRebalancing {
		logger.Log.Error("could not add new message to batch while rebalancing")
		return
	}
	if b.checkSyncFatalOrHalted() {
		return
	}

	if len(messages) == 0 {
		if isLastChunk && ctx != nil {
			if len(b.messages) > 0 {
				b.pendingAcks = append(b.pendingAcks, ctx.Ack)
			} else {
				ctx.Ack()
				b.commitAfterAck(nil)
			}
		}
		return
	}

	lastIdx := len(messages) - 1
	for i, msg := range messages {
		msgBytes := messageSize(msg)
		if len(b.messages) > 0 {
			if reason, exceed := b.preAppendLimitReason(len(b.messages), b.currentMessageBytes, msgBytes); exceed {
				b.recordFlushReason(reason)
				b.flushLocked(false)
				if b.isSyncHalted() {
					return
				}
			}
		}

		b.messages = append(b.messages, msg)
		b.currentMessageBytes = nextBatchBytes(b.currentMessageBytes, msgBytes)
		if !eventTime.IsZero() {
			b.latestEventTime = eventTime
		}
		if i == lastIdx && isLastChunk && ctx != nil {
			b.pendingAcks = append(b.pendingAcks, ctx.Ack)
		}

		if reason, flush := b.postAppendFlushReason(len(b.messages), b.currentMessageBytes); flush {
			b.recordFlushReason(reason)
			b.flushLocked(false)
			if b.isSyncHalted() {
				return
			}
		}
	}
}

func (b *Batch) FlushMessages() {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()

	if b.isDcpRebalancing || b.checkSyncFatalOrHalted() {
		return
	}
	if len(b.messages) > 0 {
		b.recordFlushReason(flushReasonTicker)
		b.flushLocked(false)
		return
	}
	b.FlushPendingCommit()
}

func (b *Batch) flushLocked(suppressPanic bool) {
	if len(b.messages) == 0 {
		return
	}
	panicVal, canceled := b.executeMessagesSafe(b.messages, b.currentMessageBytes, b.latestEventTime)
	if canceled {
		b.syncCanceled.Store(true)
		b.clearBufferLocked()
		return
	}
	if panicVal != nil {
		b.recordSyncFatal(panicVal)
		b.clearBufferLocked()
		if suppressPanic || b.isStopping() || b.isClosed() {
			return
		}
		b.takeSyncFatal()
		panic(panicVal)
	}

	acks := make([]func(), len(b.pendingAcks))
	copy(acks, b.pendingAcks)
	b.clearBufferLocked()
	b.resetBatchTicker()

	for _, ack := range acks {
		if ack != nil {
			ack()
		}
	}
	if len(acks) > 0 {
		b.commitAfterAck(nil)
	}
}

func (b *Batch) resetBatchTicker() {
	if b.batchTickerDuration <= 0 {
		return
	}
	b.loopMu.Lock()
	if b.batchTicker != nil && !b.isClosed() {
		b.batchTicker.Reset(b.batchTickerDuration)
	}
	b.loopMu.Unlock()
}

// ProcessBatch processes a micro-batch delivered by go-dcp's BatchConsumer.
// Offsets are acknowledged via ackFn strictly after every mapped Kafka message
// chunk in the batch has been written (or finalized by SinkResponseHandler).
func (b *Batch) ProcessBatch(
	count int,
	mapAt func(i int) (time.Time, []kafka.Message),
	ackFn func(),
	commitFn func(),
) {
	if b == nil || count <= 0 {
		return
	}
	if b.pipeline != nil {
		b.processBatchPipelined(count, mapAt, ackFn, commitFn)
		return
	}
	b.processBatchSync(count, mapAt, ackFn, commitFn)
}

func (b *Batch) executeSyncChunk(chunk []kafka.Message, chunkBytes int64, latestTime time.Time) bool {
	if len(chunk) == 0 {
		return true
	}
	panicVal, canceled := b.executeMessagesSafe(chunk, chunkBytes, latestTime)
	if canceled {
		b.syncCanceled.Store(true)
		return false
	}
	if panicVal != nil {
		b.recordSyncFatal(panicVal)
		if b.isStopping() || b.isClosed() {
			return false
		}
		b.takeSyncFatal()
		panic(panicVal)
	}
	return true
}

func (b *Batch) processBatchSync(
	count int,
	mapAt func(i int) (time.Time, []kafka.Message),
	ackFn func(),
	commitFn func(),
) {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()

	if b.isDcpRebalancing {
		logger.Log.Error("could not process batch while rebalancing")
		return
	}
	if b.checkSyncFatalOrHalted() {
		return
	}

	chunk := make([]kafka.Message, 0, min(max(b.batchLimit, 16), count))
	var chunkBytes int64
	var latestTime time.Time

	flushChunk := func(reason flushReason) bool {
		if len(chunk) == 0 {
			return true
		}
		b.recordFlushReason(reason)
		ok := b.executeSyncChunk(chunk, chunkBytes, latestTime)
		clear(chunk)
		chunk = chunk[:0]
		chunkBytes = 0
		latestTime = time.Time{}
		return ok
	}

	for i := range count {
		evTime, msgs := mapAt(i)
		for _, msg := range msgs {
			msgBytes := messageSize(msg)
			if len(chunk) > 0 {
				if reason, exceed := b.preAppendLimitReason(len(chunk), chunkBytes, msgBytes); exceed && !flushChunk(reason) {
					return
				}
			}
			chunk = append(chunk, msg)
			chunkBytes = nextBatchBytes(chunkBytes, msgBytes)
			if !evTime.IsZero() {
				latestTime = evTime
			}
			if reason, flush := b.postAppendFlushReason(len(chunk), chunkBytes); flush && !flushChunk(reason) {
				return
			}
		}
	}

	if !flushChunk(flushReasonBatchEnd) {
		return
	}

	if ackFn != nil {
		ackFn()
	}
	if ackFn != nil || commitFn != nil {
		b.commitAfterAck(commitFn)
	}
}

func (b *Batch) rotateFullSlot(slot *batchSlot, addBytes int64) (*batchSlot, bool, bool) {
	if len(slot.messages) == 0 {
		return slot, false, true
	}
	reason, exceed := b.preAppendLimitReason(len(slot.messages), slot.byteSize, addBytes)
	if !exceed {
		return slot, false, true
	}
	if !b.pipeline.submit(b, slot, nil, nil, false) {
		return nil, false, false
	}
	b.recordFlushReason(reason)
	next, ok := b.pipeline.acquireSlot(b, b.batchLimit)
	return next, true, ok
}

func (b *Batch) processBatchPipelined(
	count int,
	mapAt func(i int) (time.Time, []kafka.Message),
	ackFn func(),
	commitFn func(),
) {
	if !b.pipeline.beginMapping(b) {
		return
	}
	mappingActive := true
	var slot *batchSlot
	defer func() {
		if slot != nil {
			b.pipeline.recycleSlot(slot, b.batchLimit)
		}
		if mappingActive {
			b.pipeline.endMapping()
		}
	}()

	var ok bool
	slot, ok = b.pipeline.acquireSlot(b, b.batchLimit)
	if !ok {
		return
	}

	submitted := 0
	for i := range count {
		evTime, msgs := mapAt(i)
		for _, msg := range msgs {
			msgBytes := messageSize(msg)
			cur := slot
			slot = nil
			var rotated bool
			slot, rotated, ok = b.rotateFullSlot(cur, msgBytes)
			if !ok {
				return
			}
			if rotated {
				submitted++
			}
			slot.add(msg, msgBytes, evTime)
		}
	}

	if len(slot.messages) > 0 {
		reason := flushReasonBatchEnd
		if r, full := b.postAppendFlushReason(len(slot.messages), slot.byteSize); full {
			reason = r
		}
		cur := slot
		slot = nil
		mappingActive = false
		if b.pipeline.submit(b, cur, ackFn, commitFn, true) {
			b.recordFlushReason(reason)
			if b.isForceCommit() {
				b.pipeline.drain(!b.isStopping() && !b.isClosed())
			}
		}
		return
	}

	b.pipeline.recycleSlot(slot, b.batchLimit)
	slot = nil
	if submitted > 0 || ackFn != nil || commitFn != nil {
		mappingActive = false
		if b.pipeline.submitSkipped(b, ackFn, commitFn, true) && b.isForceCommit() {
			b.pipeline.drain(!b.isStopping() && !b.isClosed())
		}
	}
}

func (b *Batch) executeMessagesSafe(msgs []kafka.Message, estBytes int64, eventTime time.Time) (panicVal any, canceled bool) {
	defer func() {
		if r := recover(); r != nil {
			if b.isShutdownPanicVal(r) {
				canceled = true
				panicVal = nil
				return
			}
			panicVal = r
		}
	}()
	return nil, b.executeMessages(msgs, estBytes, eventTime)
}

func countTopicStats(msgs []kafka.Message) map[string]topicStat {
	stats := make(map[string]topicStat)
	for i := range msgs {
		st := stats[msgs[i].Topic]
		st.count++
		st.bytes += messageSize(msgs[i])
		stats[msgs[i].Topic] = st
	}
	return stats
}

func (b *Batch) recordUniformOrMixedBatchStats(msgs []kafka.Message, totalEstBytes int64, success bool) {
	if len(msgs) == 0 {
		return
	}
	firstTopic := msgs[0].Topic
	uniform := true
	for i := 1; i < len(msgs); i++ {
		if msgs[i].Topic != firstTopic {
			uniform = false
			break
		}
	}
	if uniform {
		var recordBytes int64
		if totalEstBytes >= recordBatchV2HeaderBytes {
			recordBytes = totalEstBytes - recordBatchV2HeaderBytes
		} else {
			for i := range msgs {
				recordBytes += messageSize(msgs[i])
			}
		}
		b.recordSingleTopicStat(firstTopic, int64(len(msgs)), recordBytes, success)
		return
	}
	b.recordBatchTopicStats(countTopicStats(msgs), success)
}

func (b *Batch) recordFailedBatchStats(pending []kafka.Message, writeErrors kafka.WriteErrors) {
	if len(writeErrors) > 0 && len(writeErrors) == len(pending) {
		var okStats, errStats map[string]topicStat
		for i, we := range writeErrors {
			msgBytes := messageSize(pending[i])
			if we == nil {
				if okStats == nil {
					okStats = make(map[string]topicStat)
				}
				st := okStats[pending[i].Topic]
				st.count++
				st.bytes += msgBytes
				okStats[pending[i].Topic] = st
				continue
			}
			if errStats == nil {
				errStats = make(map[string]topicStat)
			}
			st := errStats[pending[i].Topic]
			st.count++
			st.bytes += msgBytes
			errStats[pending[i].Topic] = st
		}
		b.recordBatchTopicStats(okStats, true)
		b.recordBatchTopicStats(errStats, false)
		return
	}
	b.recordBatchTopicStats(countTopicStats(pending), false)
}

type pendingChunk struct {
	msgs  []kafka.Message
	bytes int64
}

func (b *Batch) appendSplitChunks(stack []pendingChunk, msgs []kafka.Message) []pendingChunk {
	b.batchSplitTotal.Add(1)
	mid := len(msgs) / 2
	left := msgs[:mid]
	right := msgs[mid:]
	logger.Log.Warn(
		"splitting batch after broker message size too large error",
		"messages", len(msgs),
		"left", len(left),
		"right", len(right),
	)
	// Push right first so left is popped and sent first, preserving message order.
	return append(stack,
		pendingChunk{msgs: right, bytes: totalSizeOfMessages(right)},
		pendingChunk{msgs: left, bytes: totalSizeOfMessages(left)},
	)
}

func (b *Batch) finalizeMessageOutcome(ctx context.Context, msg kafka.Message, err error) {
	msgBytes := messageSize(msg)
	if err == nil {
		b.recordTopicOutcomeBytes(msg.Topic, msgBytes, true)
		if b.sinkResponseHandler != nil {
			b.sinkResponseHandler.OnSuccess(&gKafka.SinkResponseHandlerContext{
				Context: ctx,
				Message: convertKafkaMessage(msg),
				Err:     nil,
			})
		}
		return
	}
	b.recordTopicOutcomeBytes(msg.Topic, msgBytes, false)
	if b.sinkResponseHandler != nil {
		b.sinkResponseHandler.OnError(&gKafka.SinkResponseHandlerContext{
			Context: ctx,
			Message: convertKafkaMessage(msg),
			Err:     err,
		})
	}
}

func hasSplitKeyOrderingConflict(
	msgs []kafka.Message,
	writeErrors kafka.WriteErrors,
	maxSucceededByKey map[string]int,
) bool {
	if len(maxSucceededByKey) == 0 {
		return false
	}
	// Never re-split an earlier MessageSizeTooLarge record if a later record for
	// the same (topic, key) already succeeded, or stale state could overwrite newer data.
	for i, we := range writeErrors {
		if we == nil || !errors.Is(we, kafka.MessageSizeTooLarge) || len(msgs[i].Key) == 0 {
			continue
		}
		if maxIdx, ok := maxSucceededByKey[msgs[i].Topic+"\x00"+string(msgs[i].Key)]; ok && i < maxIdx {
			return true
		}
	}
	return false
}

func (b *Batch) trySplitWriteErrors(
	ctx context.Context,
	msgs []kafka.Message,
	writeErrors kafka.WriteErrors,
) ([]kafka.Message, bool) {
	if len(writeErrors) != len(msgs) {
		return nil, false
	}
	tooLargeCount := 0
	hasOtherErr := false
	var maxSucceededByKey map[string]int
	for i, we := range writeErrors {
		if we == nil {
			if len(msgs[i].Key) > 0 {
				if maxSucceededByKey == nil {
					maxSucceededByKey = make(map[string]int)
				}
				maxSucceededByKey[msgs[i].Topic+"\x00"+string(msgs[i].Key)] = i
			}
			continue
		}
		if errors.Is(we, kafka.MessageSizeTooLarge) {
			tooLargeCount++
		} else {
			hasOtherErr = true
		}
	}
	if tooLargeCount <= 1 || (b.sinkResponseHandler == nil && hasOtherErr) {
		return nil, false
	}
	if hasSplitKeyOrderingConflict(msgs, writeErrors, maxSucceededByKey) {
		return nil, false
	}

	tooLarge := make([]kafka.Message, 0, tooLargeCount)
	for i, we := range writeErrors {
		if ctx.Err() != nil {
			return nil, true
		}
		if we != nil && errors.Is(we, kafka.MessageSizeTooLarge) {
			tooLarge = append(tooLarge, msgs[i])
			continue
		}
		b.finalizeMessageOutcome(ctx, msgs[i], we)
	}
	return tooLarge, true
}

func (b *Batch) handleFlushError(
	reqCtx context.Context,
	stack []pendingChunk,
	pending []kafka.Message,
	err error,
) []pendingChunk {
	var writeErrors kafka.WriteErrors
	var tooLargeErr kafka.MessageTooLargeError

	switch {
	case errors.As(err, &writeErrors):
		if toSplit, handled := b.trySplitWriteErrors(reqCtx, pending, writeErrors); handled {
			if len(toSplit) > 1 {
				return b.appendSplitChunks(stack, toSplit)
			}
			return stack
		}
		if b.sinkResponseHandler != nil {
			b.handleWriteError(reqCtx, pending, writeErrors, err)
			return stack
		}
	case errors.As(err, &tooLargeErr):
		if b.sinkResponseHandler != nil {
			if next := b.handleMessageTooLargeError(reqCtx, pending, tooLargeErr); len(next) > 0 {
				return append(stack, pendingChunk{msgs: next, bytes: totalSizeOfMessages(next)})
			}
			return stack
		}
	case errors.Is(err, kafka.MessageSizeTooLarge) && len(pending) > 1:
		return b.appendSplitChunks(stack, pending)
	default:
		if b.sinkResponseHandler != nil {
			b.recordBatchTopicStats(countTopicStats(pending), false)
			logger.Log.Error("batch producer flush default error", "error", config.SanitizeURLCredentialsInText(err.Error()))
			b.handleResponseError(reqCtx, pending, err)
			return stack
		}
	}

	b.recordFailedBatchStats(pending, writeErrors)
	safeErr := fmt.Errorf("batch producer flush error: %s", config.SanitizeURLCredentialsInText(err.Error()))
	logger.Log.Error("error while flush", "error", safeErr)
	panic(fmt.Errorf("batch producer flush error: %w", err))
}

func buildBatchItems(msgs []kafka.Message) []*gKafka.BatchItem {
	items := make([]*gKafka.BatchItem, len(msgs))
	backingItems := make([]gKafka.BatchItem, len(msgs))
	backingMsgs := make([]message.KafkaMessage, len(msgs))
	for i := range msgs {
		backingMsgs[i] = message.KafkaMessage{
			Topic:     msgs[i].Topic,
			Headers:   msgs[i].Headers,
			Key:       msgs[i].Key,
			Value:     msgs[i].Value,
			EventTime: msgs[i].Time,
		}
		backingItems[i].Message = &backingMsgs[i]
		items[i] = &backingItems[i]
	}
	return items
}

func extractActiveMessages(items []*gKafka.BatchItem) (msgs []kafka.Message, skipped int) {
	msgs = make([]kafka.Message, 0, len(items))
	for _, item := range items {
		if item == nil {
			continue
		}
		if item.IsSkipped {
			skipped++
			continue
		}
		if item.Message == nil {
			continue
		}
		msgs = append(msgs, kafka.Message{
			Topic:   item.Message.Topic,
			Headers: item.Message.Headers,
			Key:     item.Message.Key,
			Value:   item.Message.Value,
			Time:    item.Message.EventTime,
		})
	}
	return msgs, skipped
}

func buildProduceChunks(msgs []kafka.Message, maxCount int, maxBytes int64) []pendingChunk {
	if len(msgs) == 0 {
		return nil
	}
	var chunks []pendingChunk
	start := 0
	var curBytes int64
	for i := range msgs {
		msgBytes := messageSize(msgs[i])
		exceedCount := maxCount > 0 && i-start >= maxCount
		exceedBytes := maxBytes > 0 && nextBatchBytes(curBytes, msgBytes) > maxBytes
		if i > start && (exceedCount || exceedBytes) {
			chunks = append(chunks, pendingChunk{msgs: msgs[start:i], bytes: curBytes})
			start = i
			curBytes = 0
		}
		curBytes = nextBatchBytes(curBytes, msgBytes)
	}
	chunks = append(chunks, pendingChunk{msgs: msgs[start:], bytes: curBytes})
	for i, j := 0, len(chunks)-1; i < j; i, j = i+1, j-1 {
		chunks[i], chunks[j] = chunks[j], chunks[i]
	}
	return chunks
}

func (b *Batch) runBeforeProduce(
	reqCtx context.Context,
	msgs []kafka.Message,
) (*gKafka.SinkResponseHandlerProduceContext, []kafka.Message, bool) {
	produceCtx := &gKafka.SinkResponseHandlerProduceContext{
		Context:    reqCtx,
		BatchItems: buildBatchItems(msgs),
	}
	b.sinkResponseHandler.OnBeforeProduce(produceCtx)
	if reqCtx.Err() != nil {
		return produceCtx, nil, true
	}
	activeMsgs, skipped := extractActiveMessages(produceCtx.BatchItems)
	if skipped > 0 {
		b.messageSkippedTotal.Add(uint64(skipped))
	}
	return produceCtx, activeMsgs, false
}

func (b *Batch) writeProduceChunks(reqCtx context.Context, stack []pendingChunk, eventTime time.Time) bool {
	w, releaseWriter := b.acquireWriter()
	if w == nil {
		if reqCtx.Err() != nil {
			return true
		}
		panic(errors.New("batch producer writer is nil"))
	}
	if releaseWriter != nil {
		defer releaseWriter()
	}

	b.batchInFlight.Add(1)
	defer b.batchInFlight.Add(-1)

	for len(stack) > 0 {
		top := stack[len(stack)-1]
		stack[len(stack)-1] = pendingChunk{}
		stack = stack[:len(stack)-1]

		if reqCtx.Err() != nil {
			return true
		}

		startedTime := time.Now()
		err := w.WriteMessages(reqCtx, top.msgs...)
		elapsed := time.Since(startedTime)

		if err != nil && b.isShutdownCancellation(err) {
			return true
		}

		b.recordProduceMetrics(elapsed, len(top.msgs), top.bytes, err)

		if err == nil {
			b.recordUniformOrMixedBatchStats(top.msgs, top.bytes, true)
			if b.sinkResponseHandler != nil {
				b.handleResponseSuccess(reqCtx, top.msgs)
				if reqCtx.Err() != nil {
					return true
				}
			}
			continue
		}

		stack = b.handleFlushError(reqCtx, stack, top.msgs, err)
		if reqCtx.Err() != nil {
			return true
		}
	}

	b.recordProcessLatency(eventTime)
	return false
}

func (b *Batch) executeMessages(msgs []kafka.Message, estBytes int64, eventTime time.Time) bool {
	reqCtx := b.requestContext()
	if reqCtx.Err() != nil {
		return true
	}

	var produceCtx *gKafka.SinkResponseHandlerProduceContext
	var stack []pendingChunk
	if b.sinkResponseHandler != nil {
		var activeMsgs []kafka.Message
		var canceled bool
		produceCtx, activeMsgs, canceled = b.runBeforeProduce(reqCtx, msgs)
		if canceled {
			return true
		}
		if len(activeMsgs) == 0 {
			b.sinkResponseHandler.OnAfterProduce(produceCtx)
			return reqCtx.Err() != nil
		}
		stack = buildProduceChunks(activeMsgs, b.batchLimit, b.batchBytes)
	} else {
		stack = []pendingChunk{{msgs: msgs, bytes: estBytes}}
	}

	if b.writeProduceChunks(reqCtx, stack, eventTime) {
		return true
	}

	if b.sinkResponseHandler != nil {
		b.sinkResponseHandler.OnAfterProduce(produceCtx)
		if reqCtx.Err() != nil {
			return true
		}
	}
	return false
}

func (b *Batch) handleWriteError(ctx context.Context, msgs []kafka.Message, writeErrors kafka.WriteErrors, fallbackErr error) {
	if len(writeErrors) != len(msgs) {
		logger.Log.Warn(
			"kafka write errors length mismatch; reporting all batch messages as failed",
			"errors", len(writeErrors),
			"messages", len(msgs),
		)
		b.recordBatchTopicStats(countTopicStats(msgs), false)
		b.handleResponseError(ctx, msgs, fallbackErr)
		return
	}
	for i := range writeErrors {
		if ctx.Err() != nil {
			return
		}
		b.finalizeMessageOutcome(ctx, msgs[i], writeErrors[i])
	}
}

func (b *Batch) handleResponseError(ctx context.Context, msgs []kafka.Message, err error) {
	for _, msg := range msgs {
		if ctx.Err() != nil {
			return
		}
		b.sinkResponseHandler.OnError(&gKafka.SinkResponseHandlerContext{
			Context: ctx,
			Message: convertKafkaMessage(msg),
			Err:     err,
		})
	}
}

func (b *Batch) handleResponseSuccess(ctx context.Context, msgs []kafka.Message) {
	for _, msg := range msgs {
		if ctx.Err() != nil {
			return
		}
		b.sinkResponseHandler.OnSuccess(&gKafka.SinkResponseHandlerContext{
			Context: ctx,
			Message: convertKafkaMessage(msg),
			Err:     nil,
		})
	}
}

func sameMessageIdentity(a, b kafka.Message) bool {
	return a.Topic == b.Topic && bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value)
}

func (b *Batch) handleMessageTooLargeError(
	ctx context.Context,
	msgs []kafka.Message,
	mTooLargeError kafka.MessageTooLargeError,
) []kafka.Message {
	if ctx.Err() != nil {
		return nil
	}
	b.recordTopicOutcomeBytes(mTooLargeError.Message.Topic, messageSize(mTooLargeError.Message), false)
	b.sinkResponseHandler.OnError(&gKafka.SinkResponseHandlerContext{
		Context: ctx,
		Message: convertKafkaMessage(mTooLargeError.Message),
		Err:     mTooLargeError,
	})
	if ctx.Err() != nil {
		return nil
	}

	if len(mTooLargeError.Remaining) > 0 && len(mTooLargeError.Remaining) < len(msgs) {
		return mTooLargeError.Remaining
	}

	// If a writer returned MessageTooLargeError without a strictly smaller Remaining
	// slice, report all unsent sibling messages to OnError rather than dropping them.
	if len(msgs) > 1 {
		skippedOversized := false
		for _, msg := range msgs {
			if ctx.Err() != nil {
				return nil
			}
			if !skippedOversized && sameMessageIdentity(msg, mTooLargeError.Message) {
				skippedOversized = true
				continue
			}
			b.recordTopicOutcomeBytes(msg.Topic, messageSize(msg), false)
			b.sinkResponseHandler.OnError(&gKafka.SinkResponseHandlerContext{
				Context: ctx,
				Message: convertKafkaMessage(msg),
				Err:     mTooLargeError,
			})
		}
	}
	return nil
}

func convertKafkaMessage(src kafka.Message) *message.KafkaMessage {
	return &message.KafkaMessage{
		Topic:     src.Topic,
		Headers:   src.Headers,
		Key:       src.Key,
		Value:     src.Value,
		EventTime: src.Time,
	}
}

func sizeOfVarInt(v int64) int64 {
	u := uint64((v << 1) ^ (v >> 63)) // zigzag encoding matching kafka-go/protocol
	return int64((bits.Len64(u|1) + 6) / 7)
}

func sizeOfVarBytes(n int) int64 {
	if n == 0 {
		return 1 // both -1 (nil) and 0 (empty) encode to 1 byte in zigzag varint
	}
	ln := int64(n)
	return sizeOfVarInt(ln) + ln
}

func nextBatchBytes(currentBytes, msgBytes int64) int64 {
	if currentBytes == 0 {
		return recordBatchV2HeaderBytes + msgBytes
	}
	return currentBytes + msgBytes
}

// messageSize returns a conservative upper bound on the encoded Kafka RecordBatch v2
// byte size of a single record (excluding the per-batch 61-byte RecordBatch header).
// Because messages in a batch may be split across partitions by kafka-go, timestampDelta
// and offsetDelta use their worst-case zigzag varint widths (10 and 5 bytes) so the
// estimate never undercounts regardless of partition grouping or timestamp skew.
func messageSize(m kafka.Message) int64 {
	body := 1 + // attributes
		maxVarInt64Bytes + // timestampDelta
		maxVarInt32Bytes + // offsetDelta
		sizeOfVarBytes(len(m.Key)) +
		sizeOfVarBytes(len(m.Value)) +
		sizeOfVarInt(int64(len(m.Headers)))
	for _, header := range m.Headers {
		body += sizeOfVarBytes(len(header.Key)) + sizeOfVarBytes(len(header.Value))
	}
	return sizeOfVarInt(body) + body
}

// totalSizeOfMessages returns a conservative upper bound on the Kafka RecordBatch v2
// wire size when messages are encoded together in a single partition batch.
func totalSizeOfMessages(messages []kafka.Message) int64 {
	if len(messages) == 0 {
		return 0
	}
	size := recordBatchV2HeaderBytes
	for _, m := range messages {
		size += messageSize(m)
	}
	return size
}
