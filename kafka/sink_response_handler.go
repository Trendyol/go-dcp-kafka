package kafka

import (
	"context"

	"github.com/Trendyol/go-dcp-kafka/config"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
	"github.com/segmentio/kafka-go"
)

type SinkResponseHandlerContext struct {
	Context context.Context
	Message *message.KafkaMessage
	Err     error
}

type SinkResponseHandlerProduceContext struct {
	Context    context.Context
	BatchItems []*BatchItem
}

type SinkResponseHandlerInitContext struct {
	KafkaClient Client
	Writer      *kafka.Writer
	Config      config.Kafka
}

// SinkResponseHandler receives lifecycle and per-message produce callbacks.
// Implementations MUST be safe for concurrent calls when concurrentRequest > 1
// (the default is 4).
type SinkResponseHandler interface {
	OnSuccess(ctx *SinkResponseHandlerContext)
	OnError(ctx *SinkResponseHandlerContext)
	OnInit(ctx *SinkResponseHandlerInitContext)
	OnBeforeProduce(ctx *SinkResponseHandlerProduceContext)
	OnAfterProduce(ctx *SinkResponseHandlerProduceContext)
}
