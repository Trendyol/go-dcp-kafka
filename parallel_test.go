package dcpkafka

import (
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-kafka/kafka/producer"

	"github.com/Trendyol/go-dcp-kafka/config"
	"github.com/Trendyol/go-dcp-kafka/couchbase"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
	"github.com/Trendyol/go-dcp/models"
)

func TestParallelMappingKeepsSkippedPosition(t *testing.T) {
	second := make(chan struct{})
	c := &connector{}
	c.config = &config.Connector{}
	c.mapper = func(ev couchbase.Event) []message.KafkaMessage {
		if string(ev.Key) == "first" {
			select {
			case <-second:
			case <-time.After(2 * time.Second):
				t.Error("callbacks did not overlap")
			}
			return nil
		}
		close(second)
		return []message.KafkaMessage{{Topic: "events"}}
	}
	called := false
	bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 2, Workers: 2}, func(batch *models.Batch) error {
		called = true
		got := c.mapParallel(batch)
		if len(got) != 2 || len(got[0]) != 0 || len(got[1]) != 1 {
			t.Fatal("out-of-order mapper results")
		}
		return nil
	})
	for _, key := range []string{"first", "second"} {
		ev := &models.MutationEvent{}
		ev.Key = []byte(key)
		bc.OnMutation(ev)
	}
	if !called {
		t.Fatal("missing batch")
	}
}

func TestHandleBatchParallelCallbacks(t *testing.T) {
	cfg := &config.Connector{Kafka: config.Kafka{Brokers: []string{"127.0.0.1:1"}}}
	cfg.ApplyDefaults()
	p, err := producer.NewProducer(&fakeKafkaClient{}, cfg, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	c := &connector{config: cfg, producer: p}
	second := make(chan struct{})
	c.mapper = func(ev couchbase.Event) []message.KafkaMessage {
		if string(ev.Key) == "first" {
			select {
			case <-second:
			case <-time.After(2 * time.Second):
				t.Error("callbacks did not overlap")
			}
			return nil
		}
		close(second)
		return nil
	}
	bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 2, Workers: 2}, c.handleBatch)
	for _, key := range []string{"first", "second"} {
		ev := &models.MutationEvent{}
		ev.Key = []byte(key)
		bc.OnMutation(ev)
	}
	select {
	case <-second:
	default:
		t.Fatal("mapper was not invoked")
	}
}
