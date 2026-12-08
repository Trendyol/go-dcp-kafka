package dcpkafka

import "github.com/Trendyol/go-dcp-kafka/kafka/producer"

type DcpEventHandler struct {
	producerBatch  *producer.Batch
	isShuttingDown func() bool
}

func (h *DcpEventHandler) drainAndCommitSafe() {
	if h == nil || h.producerBatch == nil {
		return
	}
	if fatal := h.producerBatch.DrainErr(); fatal == nil {
		h.producerBatch.FlushPendingCommit()
	}
}

func (h *DcpEventHandler) drainAndCommitRebalance() {
	if h == nil || h.producerBatch == nil {
		return
	}
	if fatal := h.producerBatch.DrainErr(); fatal != nil {
		if !h.producerBatch.IsClosed() && !h.producerBatch.IsStopping() {
			if taken := h.producerBatch.TakeFatalErr(); taken != nil {
				panic(taken)
			}
			panic(fatal)
		}
		return
	}
	h.producerBatch.FlushPendingCommit()
}

func (h *DcpEventHandler) BeforeRebalanceStart() {
	if h == nil || h.producerBatch == nil {
		return
	}
	// Force synchronous draining (and commits in manual mode) during incremental
	// rebalance so no async Kafka writes remain in flight after vBuckets are
	// released to another pod and all acked offsets are saved before eviction.
	h.producerBatch.SetForceCommit(true)
	h.drainAndCommitRebalance()
}

func (h *DcpEventHandler) AfterRebalanceStart() {
	h.drainAndCommitRebalance()
}

func (h *DcpEventHandler) BeforeRebalanceEnd() {
	if h == nil || h.producerBatch == nil {
		return
	}
	h.producerBatch.SetForceCommit(true)
	h.drainAndCommitRebalance()
}

func (h *DcpEventHandler) AfterRebalanceEnd() {
	if h == nil || h.producerBatch == nil {
		return
	}
	if !h.producerBatch.IsShuttingDown() && (h.isShuttingDown == nil || !h.isShuttingDown()) {
		h.producerBatch.SetForceCommit(false)
	}
}

func (h *DcpEventHandler) BeforeStreamStart() {
	if h == nil || h.producerBatch == nil {
		return
	}
	if !h.producerBatch.IsShuttingDown() && (h.isShuttingDown == nil || !h.isShuttingDown()) {
		h.producerBatch.SetStopping(false)
		h.producerBatch.SetForceCommit(false)
		if fatal := h.producerBatch.TakeFatalErr(); fatal != nil {
			panic(fatal)
		}
	}
	h.producerBatch.PrepareEndRebalancing()
}

func (h *DcpEventHandler) AfterStreamStart() {
}

func (h *DcpEventHandler) BeforeStreamStop() {
	if h == nil || h.producerBatch == nil {
		return
	}
	// BatchConsumer flushes buffered items prior to this hook and may flush
	// drained stragglers during teardown; force-commit plus non-panicking Drain
	// ensures in-flight Kafka writes complete and acknowledged offsets are persisted
	// without aborting go-dcp cleanupOnce. Any latched fatal async error stays
	// available for connector.Start() to re-panic.
	h.producerBatch.SetStopping(true)
	h.producerBatch.SetForceCommit(true)
	h.drainAndCommitSafe()
}

func (h *DcpEventHandler) AfterStreamStop() {
}
