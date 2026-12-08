package dcpkafka

import (
	"github.com/Trendyol/go-dcp-kafka/couchbase"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
	"github.com/Trendyol/go-dcp/models"
)

type Mapper func(event couchbase.Event) []message.KafkaMessage

// BatchMapper is an optional batch-level mapper invoked on the go-dcp
// BatchConsumer pipeline with an owned micro-batch of DCP events (for example,
// to perform batched lookups or enrichment). Returned outer slice entries map
// 1:1 to batch.Items by index; nil/empty inner slices or a shorter outer slice
// skip those items. Callers must treat batch.Items as read-only and must not
// call batch.Ack or batch.Commit directly (the connector owns offset
// acknowledgment after Kafka writes succeed).
type BatchMapper func(batch *models.Batch) [][]message.KafkaMessage

// DefaultMapper maps DCP mutations to a single KafkaMessage carrying Key and
// Value, skipping deletions, expirations, and zero-value events.
func DefaultMapper(event couchbase.Event) []message.KafkaMessage {
	if !event.IsMutated || event.IsExpired || event.IsDeleted {
		return nil
	}
	return []message.KafkaMessage{
		{
			Key:   event.Key,
			Value: event.Value,
		},
	}
}
