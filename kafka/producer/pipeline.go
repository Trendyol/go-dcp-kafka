package producer

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	defaultMaxRetainedKeys = 4096
	maxRetainedPendingAcks = 256
)

func maxRetainedSliceCap(sizeLimit int) int {
	if sizeLimit > 0 {
		return max(sizeLimit*4, 64)
	}
	return defaultMaxRetainedKeys
}

type batchSlot struct {
	latestEventTime time.Time
	messages        []kafka.Message
	batchKeys       map[string]struct{}
	byteSize        int64
}

func newBatchSlot(initialCap int) *batchSlot {
	c := max(initialCap, 0)
	return &batchSlot{
		messages:  make([]kafka.Message, 0, c),
		batchKeys: make(map[string]struct{}, c),
	}
}

func (s *batchSlot) add(msg kafka.Message, msgBytes int64, eventTime time.Time) {
	s.messages = append(s.messages, msg)
	s.byteSize = nextBatchBytes(s.byteSize, msgBytes)
	if !eventTime.IsZero() {
		s.latestEventTime = eventTime
	}
	if len(msg.Key) > 0 {
		s.batchKeys[msg.Topic+"\x00"+string(msg.Key)] = struct{}{}
	}
}

func (s *batchSlot) resetMessages(sizeLimit int) {
	maxCap := maxRetainedSliceCap(sizeLimit)
	if cap(s.messages) > maxCap {
		s.messages = make([]kafka.Message, 0, max(sizeLimit, 0))
	} else {
		clear(s.messages)
		s.messages = s.messages[:0]
	}
	s.latestEventTime = time.Time{}
	s.byteSize = 0
}

func (s *batchSlot) resetKeys(sizeLimit int) {
	maxCap := maxRetainedSliceCap(sizeLimit)
	if len(s.batchKeys) > maxCap {
		s.batchKeys = make(map[string]struct{}, max(sizeLimit, 0))
	} else {
		clear(s.batchKeys)
	}
}

func (s *batchSlot) reset(sizeLimit int) {
	s.resetMessages(sizeLimit)
	s.resetKeys(sizeLimit)
}

type pendingAckEntry struct {
	ackFn    func()
	commitFn func()
	done     bool
	failed   bool
}

// producerPipeline keeps up to maxInFlight independent Kafka WriteMessages calls
// running concurrently while strictly preserving:
//   - per-(topic, key) write ordering via activeKeys conflict waiting, and
//   - FIFO at-least-once offset acknowledgment via pendingAcks.
type producerPipeline struct {
	cond                 *sync.Cond
	activeKeys           map[string]int
	freeSlots            []*batchSlot
	pendingAcks          []*pendingAckEntry
	fatalErr             any
	pendingHead          int
	peakActiveKeys       int
	maxRetainedKeys      int
	maxInFlight          int
	inFlight             int
	inMapping            int
	mu                   sync.Mutex
	slotWaitTotal        atomic.Uint64
	keyConflictWaitTotal atomic.Uint64
	acking               bool
	canceled             bool
}

func newProducerPipeline(maxInFlight, batchLimit int) *producerPipeline {
	retained := max(defaultMaxRetainedKeys, maxInFlight*max(batchLimit, 0))
	p := &producerPipeline{
		activeKeys:      make(map[string]int),
		freeSlots:       make([]*batchSlot, 0, maxInFlight+1),
		maxRetainedKeys: retained,
		maxInFlight:     maxInFlight,
	}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *producerPipeline) pendingLenLocked() int {
	return len(p.pendingAcks) - p.pendingHead
}

func (p *producerPipeline) pendingCount() int {
	p.mu.Lock()
	n := p.pendingLenLocked()
	p.mu.Unlock()
	return n
}

func (p *producerPipeline) popPendingLocked() {
	p.pendingAcks[p.pendingHead] = nil
	p.pendingHead++
	if p.pendingHead == len(p.pendingAcks) {
		p.pendingHead = 0
		if cap(p.pendingAcks) > maxRetainedPendingAcks {
			p.pendingAcks = nil
		} else {
			p.pendingAcks = p.pendingAcks[:0]
		}
	} else if p.pendingHead >= 64 && p.pendingHead*2 >= len(p.pendingAcks) {
		rem := copy(p.pendingAcks, p.pendingAcks[p.pendingHead:])
		clear(p.pendingAcks[rem:])
		p.pendingAcks = p.pendingAcks[:rem]
		p.pendingHead = 0
	}
}

func (p *producerPipeline) clearPendingLocked() {
	clear(p.pendingAcks[p.pendingHead:])
	p.pendingHead = 0
	if cap(p.pendingAcks) > maxRetainedPendingAcks {
		p.pendingAcks = nil
	} else {
		p.pendingAcks = p.pendingAcks[:0]
	}
}

func (p *producerPipeline) wake() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.cond.Broadcast()
	p.mu.Unlock()
}

func (p *producerPipeline) beginMapping(b *Batch) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if b.isClosed() || p.canceled {
		return false
	}
	if p.fatalErr != nil && b.isStopping() {
		return false
	}
	p.inMapping++
	return true
}

func (p *producerPipeline) endMapping() {
	p.mu.Lock()
	p.inMapping--
	p.cond.Broadcast()
	p.mu.Unlock()
}

func (p *producerPipeline) acquireSlot(b *Batch, initialCap int) (*batchSlot, bool) {
	p.mu.Lock()
	if p.fatalErr != nil {
		if b != nil && (b.isStopping() || b.isClosed()) {
			p.mu.Unlock()
			return nil, false
		}
		err := p.waitAndTakeFatalLocked()
		p.mu.Unlock()
		panic(err)
	}
	if p.canceled || (b != nil && b.isClosed()) {
		p.mu.Unlock()
		return nil, false
	}
	if n := len(p.freeSlots); n > 0 {
		slot := p.freeSlots[n-1]
		p.freeSlots[n-1] = nil
		p.freeSlots = p.freeSlots[:n-1]
		p.mu.Unlock()
		return slot, true
	}
	p.mu.Unlock()
	return newBatchSlot(initialCap), true
}

func (p *producerPipeline) recycleSlot(slot *batchSlot, sizeLimit int) {
	if slot == nil {
		return
	}
	slot.reset(sizeLimit)
	p.mu.Lock()
	if len(p.freeSlots) <= p.maxInFlight {
		p.freeSlots = append(p.freeSlots, slot)
	}
	p.mu.Unlock()
}

func (p *producerPipeline) abortSubmitLocked(b *Batch, slot *batchSlot, releaseMapping bool) {
	slot.reset(b.batchLimit)
	if len(p.freeSlots) <= p.maxInFlight {
		p.freeSlots = append(p.freeSlots, slot)
	}
	if releaseMapping {
		p.inMapping--
		p.cond.Broadcast()
	}
}

func (p *producerPipeline) submit(b *Batch, slot *batchSlot, ackFn, commitFn func(), releaseMapping bool) bool {
	p.mu.Lock()
	waitedSlot := false
	waitedKey := false
	for p.fatalErr == nil && !p.canceled && !b.isClosed() {
		slotBusy := p.inFlight >= p.maxInFlight
		keyBusy := p.hasKeyConflictLocked(slot.batchKeys)
		if !slotBusy && !keyBusy {
			break
		}
		if slotBusy && !waitedSlot {
			waitedSlot = true
			p.slotWaitTotal.Add(1)
		}
		if keyBusy && !waitedKey {
			waitedKey = true
			p.keyConflictWaitTotal.Add(1)
		}
		p.cond.Wait()
	}
	if p.fatalErr != nil {
		p.abortSubmitLocked(b, slot, releaseMapping)
		if b.isStopping() || b.isClosed() {
			p.mu.Unlock()
			return false
		}
		err := p.waitAndTakeFatalLocked()
		p.mu.Unlock()
		panic(err)
	}
	if p.canceled || b.isClosed() {
		p.abortSubmitLocked(b, slot, releaseMapping)
		p.mu.Unlock()
		return false
	}

	for k := range slot.batchKeys {
		p.activeKeys[k]++
	}
	if len(p.activeKeys) > p.peakActiveKeys {
		p.peakActiveKeys = len(p.activeKeys)
	}
	entry := &pendingAckEntry{ackFn: ackFn, commitFn: commitFn}
	p.pendingAcks = append(p.pendingAcks, entry)
	p.inFlight++
	if releaseMapping {
		p.inMapping--
	}
	p.mu.Unlock()

	go p.runSlot(b, slot, entry)
	return true
}

func (p *producerPipeline) submitSkipped(b *Batch, ackFn, commitFn func(), releaseMapping bool) bool {
	p.mu.Lock()
	if releaseMapping {
		p.inMapping--
		p.cond.Broadcast()
	}
	if p.fatalErr != nil {
		if b.isStopping() || b.isClosed() {
			p.mu.Unlock()
			return false
		}
		err := p.waitAndTakeFatalLocked()
		p.mu.Unlock()
		panic(err)
	}
	if p.canceled || b.isClosed() {
		p.mu.Unlock()
		return false
	}
	p.pendingAcks = append(p.pendingAcks, &pendingAckEntry{
		ackFn:    ackFn,
		commitFn: commitFn,
		done:     true,
	})
	p.drainReadyAcksLocked(b)
	if p.fatalErr != nil {
		if b.isStopping() || b.isClosed() {
			p.mu.Unlock()
			return false
		}
		err := p.waitAndTakeFatalLocked()
		p.mu.Unlock()
		panic(err)
	}
	p.mu.Unlock()
	return true
}

func (p *producerPipeline) runSlot(b *Batch, slot *batchSlot, entry *pendingAckEntry) {
	slotPanic, canceled := b.executeMessagesSafe(slot.messages, slot.byteSize, slot.latestEventTime)
	// Neither kafka-go nor convertKafkaMessage retains slot.messages, so clear it
	// without reallocation and outside p.mu to keep critical sections small.
	slot.resetMessages(b.batchLimit)

	p.mu.Lock()
	for k := range slot.batchKeys {
		if rem := p.activeKeys[k] - 1; rem <= 0 {
			delete(p.activeKeys, k)
		} else {
			p.activeKeys[k] = rem
		}
	}
	p.inFlight--
	if p.inFlight == 0 && p.peakActiveKeys > p.maxRetainedKeys {
		p.activeKeys = make(map[string]int)
		p.peakActiveKeys = 0
	}
	slot.resetKeys(b.batchLimit)
	if len(p.freeSlots) <= p.maxInFlight {
		p.freeSlots = append(p.freeSlots, slot)
	}

	if slotPanic != nil {
		entry.failed = true
		if p.fatalErr == nil {
			p.fatalErr = slotPanic
		}
		p.cond.Broadcast()
		p.mu.Unlock()
		return
	}
	if canceled {
		entry.failed = true
		p.canceled = true
		p.cond.Broadcast()
		p.mu.Unlock()
		return
	}

	entry.done = true
	p.cond.Broadcast()
	p.drainReadyAcksLocked(b)
	p.mu.Unlock()
}

func runAckAndCommitSafe(b *Batch, ackFn, commitFn func()) (panicVal any) {
	defer func() {
		if r := recover(); r != nil {
			panicVal = r
		}
	}()
	if ackFn != nil {
		ackFn()
	}
	if ackFn != nil || commitFn != nil {
		b.commitAfterAck(commitFn)
	}
	return nil
}

func (p *producerPipeline) drainReadyAcksLocked(b *Batch) {
	if p.acking {
		return
	}
	p.acking = true
	defer func() {
		p.acking = false
		p.cond.Broadcast()
	}()
	for p.pendingLenLocked() > 0 && p.fatalErr == nil && !p.canceled {
		head := p.pendingAcks[p.pendingHead]
		if !head.done || head.failed {
			break
		}
		p.popPendingLocked()
		p.mu.Unlock()
		ackPanic := runAckAndCommitSafe(b, head.ackFn, head.commitFn)
		p.mu.Lock()
		if ackPanic != nil {
			if p.fatalErr == nil {
				p.fatalErr = ackPanic
			}
			break
		}
	}
}

func (p *producerPipeline) drain(repanic bool) any {
	p.mu.Lock()
	p.waitIdleLocked()
	if p.fatalErr != nil {
		p.clearPendingLocked()
		err := p.fatalErr
		if repanic {
			p.fatalErr = nil
			p.mu.Unlock()
			panic(err)
		}
		p.mu.Unlock()
		return err
	}
	if p.canceled {
		p.clearPendingLocked()
	}
	p.mu.Unlock()
	return nil
}

func (p *producerPipeline) takeFatal() any {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.waitIdleLocked()
	if p.fatalErr == nil {
		return nil
	}
	p.clearPendingLocked()
	err := p.fatalErr
	p.fatalErr = nil
	return err
}

func (p *producerPipeline) hasFatal() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.fatalErr != nil
}

func (p *producerPipeline) wasCanceled() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.canceled
}

func (p *producerPipeline) waitWorkersIdleLocked() {
	for p.inFlight > 0 || p.acking {
		p.cond.Wait()
	}
}

func (p *producerPipeline) waitIdleLocked() {
	for p.inFlight > 0 || p.acking || p.inMapping > 0 {
		p.cond.Wait()
	}
}

func (p *producerPipeline) waitAndTakeFatalLocked() any {
	seen := p.fatalErr
	p.waitWorkersIdleLocked()
	p.clearPendingLocked()
	if p.fatalErr != nil {
		err := p.fatalErr
		p.fatalErr = nil
		return err
	}
	return seen
}

func (p *producerPipeline) hasKeyConflictLocked(slotKeys map[string]struct{}) bool {
	if len(p.activeKeys) == 0 || len(slotKeys) == 0 {
		return false
	}
	if len(slotKeys) <= len(p.activeKeys) {
		for k := range slotKeys {
			if _, busy := p.activeKeys[k]; busy {
				return true
			}
		}
		return false
	}
	for k := range p.activeKeys {
		if _, busy := slotKeys[k]; busy {
			return true
		}
	}
	return false
}
