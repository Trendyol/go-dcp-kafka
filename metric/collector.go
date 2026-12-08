package metric

import (
	"math"

	"github.com/Trendyol/go-dcp-kafka/kafka/producer"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/prometheus/client_golang/prometheus"
)

type Collector struct {
	producer producer.Producer

	kafkaConnectorLatency        *prometheus.Desc
	kafkaConnectorLatencySeconds *prometheus.Desc
	batchProduceLatency          *prometheus.Desc
	batchProduceDurationSeconds  *prometheus.Desc
	mapperDurationSeconds        *prometheus.Desc
	checkpointCommitDuration     *prometheus.Desc
	batchSize                    *prometheus.Desc
	batchByteSize                *prometheus.Desc
	batchInFlight                *prometheus.Desc
	pipelinePendingAcks          *prometheus.Desc
	writerPoolSize               *prometheus.Desc
	lastProduceTimestampSeconds  *prometheus.Desc
	batchRequestTotal            *prometheus.Desc
	batchFlushTotal              *prometheus.Desc
	batchSplitTotal              *prometheus.Desc
	produceErrorTotal            *prometheus.Desc
	dcpEventTotal                *prometheus.Desc
	eventSkippedTotal            *prometheus.Desc
	pipelineSlotWaitTotal        *prometheus.Desc
	pipelineKeyConflictWaitTotal *prometheus.Desc
	checkpointCommitTotal        *prometheus.Desc
	rejectionLogTotal            *prometheus.Desc
	rejectionLogTruncatedTotal   *prometheus.Desc
	messageTotal                 *prometheus.Desc
	messageBytesTotal            *prometheus.Desc
}

func (s *Collector) Describe(ch chan<- *prometheus.Desc) {
	if s == nil {
		return
	}
	descs := []*prometheus.Desc{
		s.kafkaConnectorLatency,
		s.kafkaConnectorLatencySeconds,
		s.batchProduceLatency,
		s.batchProduceDurationSeconds,
		s.mapperDurationSeconds,
		s.checkpointCommitDuration,
		s.batchSize,
		s.batchByteSize,
		s.batchInFlight,
		s.pipelinePendingAcks,
		s.writerPoolSize,
		s.lastProduceTimestampSeconds,
		s.batchRequestTotal,
		s.batchFlushTotal,
		s.batchSplitTotal,
		s.produceErrorTotal,
		s.dcpEventTotal,
		s.eventSkippedTotal,
		s.pipelineSlotWaitTotal,
		s.pipelineKeyConflictWaitTotal,
		s.checkpointCommitTotal,
		s.rejectionLogTotal,
		s.rejectionLogTruncatedTotal,
		s.messageTotal,
		s.messageBytesTotal,
	}
	for _, d := range descs {
		if d != nil {
			ch <- d
		}
	}
}

func emitConstMetric(
	ch chan<- prometheus.Metric,
	desc *prometheus.Desc,
	valueType prometheus.ValueType,
	val float64,
	labels ...string,
) {
	if desc == nil {
		return
	}
	if valueType == prometheus.CounterValue && val < 0 {
		logger.Log.Warn("skipping negative prometheus counter metric", "desc", desc.String(), "value", val)
		return
	}
	m, err := prometheus.NewConstMetric(desc, valueType, val, labels...)
	if err != nil {
		logger.Log.Warn("failed to create prometheus metric", "error", err)
		return
	}
	ch <- m
}

func emitConstHistogram(ch chan<- prometheus.Metric, desc *prometheus.Desc, snap producer.HistogramSnapshot) {
	if desc == nil {
		return
	}
	if math.IsNaN(snap.Sum) || math.IsInf(snap.Sum, 0) || snap.Sum < 0 {
		logger.Log.Warn("skipping invalid prometheus histogram sum", "desc", desc.String(), "sum", snap.Sum)
		return
	}
	m, err := prometheus.NewConstHistogram(desc, snap.Count, snap.Sum, snap.Buckets)
	if err != nil {
		logger.Log.Warn("failed to create prometheus histogram", "error", err)
		return
	}
	ch <- m
}

func (s *Collector) Collect(ch chan<- prometheus.Metric) {
	if s == nil || s.producer.ProducerBatch == nil {
		return
	}

	snap := s.producer.SnapshotMetrics()

	emitConstMetric(ch, s.kafkaConnectorLatency, prometheus.GaugeValue, float64(snap.KafkaConnectorLatencyMs))
	emitConstHistogram(ch, s.kafkaConnectorLatencySeconds, snap.ProcessLatencyHistogram)
	emitConstMetric(ch, s.batchProduceLatency, prometheus.GaugeValue, float64(snap.BatchProduceLatencyMs))
	emitConstHistogram(ch, s.batchProduceDurationSeconds, snap.BatchProduceLatencyHistogram)
	emitConstHistogram(ch, s.mapperDurationSeconds, snap.MapperDurationHistogram)
	emitConstHistogram(ch, s.checkpointCommitDuration, snap.CheckpointCommitHistogram)

	emitConstMetric(ch, s.batchSize, prometheus.GaugeValue, float64(snap.BatchSize))
	emitConstMetric(ch, s.batchByteSize, prometheus.GaugeValue, float64(snap.BatchByteSize))
	emitConstMetric(ch, s.batchInFlight, prometheus.GaugeValue, float64(snap.BatchInFlight))
	emitConstMetric(ch, s.pipelinePendingAcks, prometheus.GaugeValue, float64(snap.PipelinePendingAcks))
	emitConstMetric(ch, s.writerPoolSize, prometheus.GaugeValue, float64(snap.WriterPoolSize))
	emitConstMetric(ch, s.lastProduceTimestampSeconds, prometheus.GaugeValue, snap.LastProduceTimestampSec)

	emitConstMetric(ch, s.batchRequestTotal, prometheus.CounterValue, float64(snap.BatchRequestSuccessTotal), "success")
	emitConstMetric(ch, s.batchRequestTotal, prometheus.CounterValue, float64(snap.BatchRequestErrorTotal), "error")
	emitConstMetric(ch, s.batchSplitTotal, prometheus.CounterValue, float64(snap.BatchSplitTotal))

	emitConstMetric(ch, s.batchFlushTotal, prometheus.CounterValue, float64(snap.BatchFlushSizeTotal), "size")
	emitConstMetric(ch, s.batchFlushTotal, prometheus.CounterValue, float64(snap.BatchFlushBytesTotal), "bytes")
	emitConstMetric(ch, s.batchFlushTotal, prometheus.CounterValue, float64(snap.BatchFlushBatchEndTotal), "batch_end")
	emitConstMetric(ch, s.batchFlushTotal, prometheus.CounterValue, float64(snap.BatchFlushTickerTotal), "ticker")
	emitConstMetric(ch, s.batchFlushTotal, prometheus.CounterValue, float64(snap.BatchFlushShutdownTotal), "shutdown")

	emitConstMetric(ch, s.produceErrorTotal, prometheus.CounterValue, float64(snap.ErrorMessageTooLargeTotal), "message_too_large")
	emitConstMetric(ch, s.produceErrorTotal, prometheus.CounterValue, float64(snap.ErrorTimeoutTotal), "timeout")
	emitConstMetric(ch, s.produceErrorTotal, prometheus.CounterValue, float64(snap.ErrorAuthorizationTotal), "authorization")
	emitConstMetric(ch, s.produceErrorTotal, prometheus.CounterValue, float64(snap.ErrorLeaderNotAvailableTotal), "leader_not_available")
	emitConstMetric(ch, s.produceErrorTotal, prometheus.CounterValue, float64(snap.ErrorCanceledTotal), "canceled")
	emitConstMetric(ch, s.produceErrorTotal, prometheus.CounterValue, float64(snap.ErrorOtherTotal), "other")

	emitConstMetric(ch, s.dcpEventTotal, prometheus.CounterValue, float64(snap.DCPEventMutationTotal), "mutation")
	emitConstMetric(ch, s.dcpEventTotal, prometheus.CounterValue, float64(snap.DCPEventDeletionTotal), "deletion")
	emitConstMetric(ch, s.dcpEventTotal, prometheus.CounterValue, float64(snap.DCPEventExpirationTotal), "expiration")
	emitConstMetric(ch, s.eventSkippedTotal, prometheus.CounterValue, float64(snap.EventSkippedTotal))

	emitConstMetric(ch, s.pipelineSlotWaitTotal, prometheus.CounterValue, float64(snap.PipelineSlotWaitTotal))
	emitConstMetric(ch, s.pipelineKeyConflictWaitTotal, prometheus.CounterValue, float64(snap.PipelineKeyConflictWaitTotal))
	emitConstMetric(ch, s.checkpointCommitTotal, prometheus.CounterValue, float64(snap.CheckpointCommitTotal))

	emitConstMetric(ch, s.rejectionLogTotal, prometheus.CounterValue, float64(snap.RejectionLogSuccessTotal), "success")
	emitConstMetric(ch, s.rejectionLogTotal, prometheus.CounterValue, float64(snap.RejectionLogErrorTotal), "error")
	emitConstMetric(ch, s.rejectionLogTruncatedTotal, prometheus.CounterValue, float64(snap.RejectionLogTruncatedTotal))

	for _, msg := range snap.Messages {
		emitConstMetric(ch, s.messageTotal, prometheus.CounterValue, float64(msg.Count), msg.Result, msg.Topic)
		emitConstMetric(ch, s.messageBytesTotal, prometheus.CounterValue, float64(msg.Bytes), msg.Result, msg.Topic)
	}
}

func newDesc(subsystem, name, help string, labels ...string) *prometheus.Desc {
	if labels == nil {
		labels = []string{}
	}
	return prometheus.NewDesc(prometheus.BuildFQName(helpers.Name, subsystem, name), help, labels, nil)
}

func NewMetricCollector(producer producer.Producer) *Collector {
	c := &Collector{producer: producer}
	c.initLatencyAndGaugeDescs()
	c.initCounterDescs()
	return c
}

func (s *Collector) initLatencyAndGaugeDescs() {
	s.kafkaConnectorLatency = newDesc(
		"kafka_connector_latency_ms",
		"current",
		"Latest end-to-end connector latency from Couchbase event time to Kafka batch produce completion in milliseconds.",
	)
	s.kafkaConnectorLatencySeconds = newDesc(
		"kafka_connector_latency",
		"seconds",
		"Histogram of end-to-end connector latency from Couchbase event time to Kafka batch produce completion in seconds.",
	)
	s.batchProduceLatency = newDesc(
		"kafka_connector_batch_produce_latency_ms",
		"current",
		"Duration of the latest Kafka batch produce request in milliseconds.",
	)
	s.batchProduceDurationSeconds = newDesc(
		"kafka_connector_batch_produce_duration",
		"seconds",
		"Histogram of Kafka batch produce request duration in seconds.",
	)
	s.mapperDurationSeconds = newDesc(
		"kafka_connector_mapper_duration",
		"seconds",
		"Histogram of time spent mapping DCP micro-batches into Kafka messages in seconds.",
	)
	s.checkpointCommitDuration = newDesc(
		"kafka_connector_checkpoint_commit_duration",
		"seconds",
		"Histogram of manual DCP checkpoint commit duration in seconds.",
	)
	s.batchSize = newDesc(
		"kafka_connector_batch_size",
		"current",
		"Number of messages sent in the latest Kafka batch produce request.",
	)
	s.batchByteSize = newDesc(
		"kafka_connector_batch_byte_size",
		"current",
		"Estimated RecordBatch v2 size in bytes sent in the latest Kafka batch produce request.",
	)
	s.batchInFlight = newDesc(
		"kafka_connector_batch_in_flight",
		"current",
		"Current number of Kafka batch produce requests in flight.",
	)
	s.pipelinePendingAcks = newDesc(
		"kafka_connector_pipeline_pending_acks",
		"current",
		"Current FIFO offset acknowledgment queue depth in the concurrent produce pipeline.",
	)
	s.writerPoolSize = newDesc(
		"kafka_connector_writer_pool_size",
		"current",
		"Current number of allocated Kafka writers in the exclusive per-slot pool.",
	)
	s.lastProduceTimestampSeconds = newDesc(
		"kafka_connector_last_produce_timestamp",
		"seconds",
		"Unix timestamp in seconds of the most recent successful Kafka batch produce request (0 before first success).",
	)
}

func (s *Collector) initCounterDescs() {
	s.batchRequestTotal = newDesc(
		"kafka_connector_batch_request",
		"total",
		"Total Kafka batch produce requests completed by outcome.",
		"result",
	)
	s.batchFlushTotal = newDesc(
		"kafka_connector_batch_flush",
		"total",
		"Total Kafka batches flushed by trigger reason.",
		"reason",
	)
	s.batchSplitTotal = newDesc(
		"kafka_connector_batch_split",
		"total",
		"Total bisection splits triggered after broker MessageSizeTooLarge responses.",
	)
	s.produceErrorTotal = newDesc(
		"kafka_connector_produce_error",
		"total",
		"Total failed Kafka batch produce attempts classified by error reason.",
		"reason",
	)
	s.dcpEventTotal = newDesc(
		"kafka_connector_dcp_event",
		"total",
		"Total DCP events received by event kind.",
		"kind",
	)
	s.eventSkippedTotal = newDesc(
		"kafka_connector_event_skipped",
		"total",
		"Total DCP events discarded by the mapper or with an unknown event kind.",
	)
	s.pipelineSlotWaitTotal = newDesc(
		"kafka_connector_pipeline_slot_wait",
		"total",
		"Total times the concurrent pipeline waited for a free in-flight produce slot.",
	)
	s.pipelineKeyConflictWaitTotal = newDesc(
		"kafka_connector_pipeline_key_conflict_wait",
		"total",
		"Total times the concurrent pipeline waited on an in-flight (topic, key) ordering conflict.",
	)
	s.checkpointCommitTotal = newDesc(
		"kafka_connector_checkpoint_commit",
		"total",
		"Total non-idle manual DCP checkpoint commits executed.",
	)
	s.rejectionLogTotal = newDesc(
		"kafka_connector_rejection_log",
		"total",
		"Total dead-letter records handled by RejectionLogSinkResponseHandler by outcome.",
		"result",
	)
	s.rejectionLogTruncatedTotal = newDesc(
		"kafka_connector_rejection_log_truncated",
		"total",
		"Total dead-letter records whose payload, key, error, or headers were truncated to fit within the broker size budget.",
	)
	s.messageTotal = newDesc(
		"kafka_connector_message",
		"total",
		"Total Kafka messages processed by outcome and target topic.",
		"result", "topic",
	)
	s.messageBytesTotal = newDesc(
		"kafka_connector_message_bytes",
		"total",
		"Total estimated RecordBatch v2 record bytes processed by outcome and target topic.",
		"result", "topic",
	)
}
