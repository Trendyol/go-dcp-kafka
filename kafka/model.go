package kafka

import (
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
)

// BatchItem represents a single Kafka message within a produce batch.
// Handlers may mutate Message or call MarkSkipped in OnBeforeProduce to
// transform or exclude individual items before writing to Kafka.
//
// Note: when concurrentRequest > 1, pipeline per-(topic, key) ordering is
// tracked on the mapped (Topic, Key) prior to OnBeforeProduce. If OnBeforeProduce
// remaps Topic or Key across messages requiring strict ordering, set
// concurrentRequest to 1.
type BatchItem struct {
	Message   *message.KafkaMessage
	IsSkipped bool
}

// MarkSkipped marks this batch item to be excluded from the Kafka produce request.
func (b *BatchItem) MarkSkipped() {
	if b == nil {
		return
	}
	b.IsSkipped = true
}
