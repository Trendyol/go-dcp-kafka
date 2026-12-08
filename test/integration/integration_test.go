package integration

import (
	"strings"
	"testing"
	"time"

	dcpkafka "github.com/Trendyol/go-dcp-kafka"
	"github.com/Trendyol/go-dcp-kafka/config"
	"github.com/Trendyol/go-dcp-kafka/couchbase"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"
)

const expectedTravelSampleDocs = 31591

func travelSampleMapper(event couchbase.Event) []message.KafkaMessage {
	trace := event.CreateChildTrace("test", map[string]any{})
	defer trace.Finish()

	if !event.IsMutated {
		return nil
	}
	return []message.KafkaMessage{
		{
			Headers: []kafka.Header{{Key: "collection", Value: []byte(event.CollectionName)}},
			Key:     event.Key,
			Value:   event.Value,
		},
	}
}

func TestTravelSampleAndMetrics(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)

	topic := uniqueName("travel-sample")
	createKafkaTopic(t, env, topic, 3, false, 1048588)

	// Verify prometheus.DefaultGatherer metrics are exposed on /metrics via go-dcp v1.4.3.
	const defaultMetricName = "go_dcp_kafka_itest_default_gauge"
	defaultGauge := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: defaultMetricName,
		Help: "integration test default gatherer gauge",
	})
	_ = prometheus.Register(defaultGauge)
	t.Cleanup(func() { prometheus.Unregister(defaultGauge) })
	defaultGauge.Set(42)

	port := pickFreePort(t)
	cfg := baseLiveConfig(env, "dcp-test", uniqueName("grp-travel"), port, config.Kafka{
		CollectionTopicMapping:   map[string]string{"_default": topic},
		ProducerBatchSize:        500,
		ProducerBatchBytes:       1048576,
		MetadataTTL:              2400 * time.Second,
		MetadataTopics:           []string{topic},
		PassEventTimeToKafkaTime: true,
	})

	conn, err := dcpkafka.NewConnectorBuilder(cfg).
		SetMapper(travelSampleMapper).
		Build()
	if err != nil {
		t.Fatalf("Build connector: %v", err)
	}
	stop := startConnectorAsync(t, conn)

	seen := make(map[string]struct{}, expectedTravelSampleDocs)
	msgs := consumeTopicUntil(t, env, topic, 3, 3*time.Minute, func(batch []kafka.Message) bool {
		for i := len(seen); i < len(batch); i++ {
			seen[string(batch[i].Key)] = struct{}{}
		}
		return len(seen) >= expectedTravelSampleDocs
	})

	if len(seen) < expectedTravelSampleDocs {
		t.Fatalf("expected %d unique keys, got %d", expectedTravelSampleDocs, len(seen))
	}
	if len(msgs[0].Headers) == 0 || msgs[0].Headers[0].Key != "collection" {
		t.Fatalf("expected custom header on produced message, got %+v", msgs[0].Headers)
	}
	if msgs[0].Time.IsZero() {
		t.Fatalf("expected non-zero kafka message timestamp with passEventTimeToKafkaTime=true")
	}

	var metricsBody string
	waitFor(t, 15*time.Second, "connector metrics exposed", func() bool {
		body, mErr := fetchMetrics(port)
		if mErr != nil {
			return false
		}
		metricsBody = body
		return strings.Contains(body, "cbgo_kafka_connector_message_total")
	})

	for _, want := range []string{
		"cbgo_kafka_connector_latency_ms_current",
		"cbgo_kafka_connector_latency_seconds_bucket",
		"cbgo_kafka_connector_batch_produce_latency_ms_current",
		"cbgo_kafka_connector_batch_produce_duration_seconds_bucket",
		"cbgo_kafka_connector_mapper_duration_seconds_bucket",
		"cbgo_kafka_connector_checkpoint_commit_duration_seconds_bucket",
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
		"cbgo_kafka_connector_message_total",
		"cbgo_kafka_connector_message_bytes_total",
		defaultMetricName,
	} {
		if !strings.Contains(metricsBody, want) {
			t.Fatalf("expected metric %q in /metrics output", want)
		}
	}

	stop()
}
