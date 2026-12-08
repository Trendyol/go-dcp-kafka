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
	batchSize                    *prometheus.Desc
	batchByteSize                *prometheus.Desc
	batchInFlight                *prometheus.Desc
	batchRequestTotal            *prometheus.Desc
	messageTotal                 *prometheus.Desc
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
		s.batchSize,
		s.batchByteSize,
		s.batchInFlight,
		s.batchRequestTotal,
		s.messageTotal,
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
	emitConstMetric(ch, s.batchSize, prometheus.GaugeValue, float64(snap.BatchSize))
	emitConstMetric(ch, s.batchByteSize, prometheus.GaugeValue, float64(snap.BatchByteSize))
	emitConstMetric(ch, s.batchInFlight, prometheus.GaugeValue, float64(snap.BatchInFlight))

	emitConstMetric(ch, s.batchRequestTotal, prometheus.CounterValue, float64(snap.BatchRequestSuccessTotal), "success")
	emitConstMetric(ch, s.batchRequestTotal, prometheus.CounterValue, float64(snap.BatchRequestErrorTotal), "error")

	for _, msg := range snap.Messages {
		emitConstMetric(ch, s.messageTotal, prometheus.CounterValue, float64(msg.Count), msg.Result, msg.Topic)
	}
}

func newDesc(subsystem, name, help string, labels ...string) *prometheus.Desc {
	if labels == nil {
		labels = []string{}
	}
	return prometheus.NewDesc(prometheus.BuildFQName(helpers.Name, subsystem, name), help, labels, nil)
}

func NewMetricCollector(producer producer.Producer) *Collector {
	return &Collector{
		producer: producer,

		kafkaConnectorLatency: newDesc(
			"kafka_connector_latency_ms",
			"current",
			"Latest end-to-end connector latency from Couchbase event time to Kafka batch produce completion in milliseconds.",
		),
		kafkaConnectorLatencySeconds: newDesc(
			"kafka_connector_latency",
			"seconds",
			"Histogram of end-to-end connector latency from Couchbase event time to Kafka batch produce completion in seconds.",
		),
		batchProduceLatency: newDesc(
			"kafka_connector_batch_produce_latency_ms",
			"current",
			"Duration of the latest Kafka batch produce request in milliseconds.",
		),
		batchProduceDurationSeconds: newDesc(
			"kafka_connector_batch_produce_duration",
			"seconds",
			"Histogram of Kafka batch produce request duration in seconds.",
		),
		batchSize: newDesc(
			"kafka_connector_batch_size",
			"current",
			"Number of messages sent in the latest Kafka batch produce request.",
		),
		batchByteSize: newDesc(
			"kafka_connector_batch_byte_size",
			"current",
			"Estimated payload size in bytes sent in the latest Kafka batch produce request.",
		),
		batchInFlight: newDesc(
			"kafka_connector_batch_in_flight",
			"current",
			"Current number of Kafka batch produce requests in flight.",
		),
		batchRequestTotal: newDesc(
			"kafka_connector_batch_request",
			"total",
			"Total Kafka batch produce requests completed by outcome.",
			"result",
		),
		messageTotal: newDesc(
			"kafka_connector_message",
			"total",
			"Total Kafka messages processed by outcome and target topic.",
			"result", "topic",
		),
	}
}
