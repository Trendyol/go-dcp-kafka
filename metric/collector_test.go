package metric

import (
	"math"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-kafka/config"
	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/Trendyol/go-dcp-kafka/kafka/producer"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"
)

type noopKafkaClient struct {
	gKafka.Client
}

func (noopKafkaClient) Producer(_ func(messages []kafka.Message, err error)) *kafka.Writer {
	return &kafka.Writer{Addr: kafka.TCP("127.0.0.1:1")}
}

func TestCollectorPedanticRegistrationAndNames(t *testing.T) {
	cfg := &config.Connector{
		Kafka: config.Kafka{
			Brokers: []string{"127.0.0.1:1"},
		},
	}
	cfg.ApplyDefaults()
	p, err := producer.NewProducer(noopKafkaClient{}, cfg, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })

	c := NewMetricCollector(p)
	reg := prometheus.NewPedanticRegistry()
	if err := reg.Register(c); err != nil {
		t.Fatalf("pedantic register failed: %v", err)
	}

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("pedantic gather failed: %v", err)
	}

	found := make(map[string]bool, len(mfs))
	for _, mf := range mfs {
		found[mf.GetName()] = true
	}

	for _, name := range []string{
		"cbgo_kafka_connector_latency_ms_current",
		"cbgo_kafka_connector_latency_seconds",
		"cbgo_kafka_connector_batch_produce_latency_ms_current",
		"cbgo_kafka_connector_batch_produce_duration_seconds",
		"cbgo_kafka_connector_mapper_duration_seconds",
		"cbgo_kafka_connector_checkpoint_commit_duration_seconds",
		"cbgo_kafka_connector_batch_size_current",
		"cbgo_kafka_connector_batch_byte_size_current",
		"cbgo_kafka_connector_batch_in_flight_current",
		"cbgo_kafka_connector_pipeline_pending_acks_current",
		"cbgo_kafka_connector_writer_pool_size_current",
		"cbgo_kafka_connector_last_produce_timestamp_seconds",
		"cbgo_kafka_connector_batch_request_total",
		"cbgo_kafka_connector_batch_flush_total",
		"cbgo_kafka_connector_batch_split_total",
		"cbgo_kafka_connector_produce_error_total",
		"cbgo_kafka_connector_dcp_event_total",
		"cbgo_kafka_connector_event_skipped_total",
		"cbgo_kafka_connector_pipeline_slot_wait_total",
		"cbgo_kafka_connector_pipeline_key_conflict_wait_total",
		"cbgo_kafka_connector_checkpoint_commit_total",
		"cbgo_kafka_connector_rejection_log_total",
		"cbgo_kafka_connector_rejection_log_truncated_total",
	} {
		if !found[name] {
			t.Fatalf("expected metric %q in gathered families: %v", name, found)
		}
	}
	for _, mf := range mfs {
		if mf.GetName() != "cbgo_kafka_connector_rejection_log_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "result" && lp.GetValue() == "truncated" {
					t.Fatal("rejection_log_total must not emit result=\"truncated\" label")
				}
			}
		}
	}
}

func TestCollectorNilAndInvalidMetricGuards(t *testing.T) {
	var nilCollector *Collector
	descCh := make(chan *prometheus.Desc, 16)
	nilCollector.Describe(descCh)
	if len(descCh) != 0 {
		t.Fatal("expected no descriptors from nil collector")
	}

	metricCh := make(chan prometheus.Metric, 16)
	nilCollector.Collect(metricCh)
	(&Collector{}).Collect(metricCh)
	if len(metricCh) != 0 {
		t.Fatal("expected no metrics from nil/empty collector")
	}

	d := newDesc("test", "counter", "help")
	emitConstMetric(metricCh, nil, prometheus.CounterValue, 1)
	emitConstMetric(metricCh, d, prometheus.CounterValue, -5)
	emitConstMetric(metricCh, d, prometheus.CounterValue, 1, "extra-bad-label")

	hd := newDesc("test", "hist", "help")
	emitConstHistogram(metricCh, nil, producer.HistogramSnapshot{})
	emitConstHistogram(metricCh, hd, producer.HistogramSnapshot{Sum: math.NaN()})
	emitConstHistogram(metricCh, hd, producer.HistogramSnapshot{Sum: math.Inf(1)})
	emitConstHistogram(metricCh, hd, producer.HistogramSnapshot{Sum: -1})
	if len(metricCh) != 0 {
		t.Fatalf("expected invalid metrics skipped, got %d", len(metricCh))
	}

	emitConstMetric(metricCh, d, prometheus.CounterValue, float64(time.Second/time.Millisecond))
	if len(metricCh) != 1 {
		t.Fatalf("expected 1 valid metric, got %d", len(metricCh))
	}
}
