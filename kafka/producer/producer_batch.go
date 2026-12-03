package producer

import (
	"context"
	"fmt"
	"sync"
	"time"

	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
	"github.com/Trendyol/go-dcp/logger"

	"github.com/Trendyol/go-dcp/models"
	"github.com/segmentio/kafka-go"
)

type Batch struct {
	sinkResponseHandler gKafka.SinkResponseHandler
	batchTicker         *time.Ticker
	Writer              *kafka.Writer
	dcpCheckpointCommit func()
	metric              *Metric
	messages            []kafka.Message
	currentMessageBytes int64
	batchTickerDuration time.Duration
	batchLimit          int
	batchBytes          int64
	flushLock           sync.Mutex
	isDcpRebalancing    bool
}

func newBatch(
	batchTime time.Duration,
	writer *kafka.Writer,
	batchLimit int,
	batchBytes int64,
	dcpCheckpointCommit func(),
	sinkResponseHandler gKafka.SinkResponseHandler,
) *Batch {
	batch := &Batch{
		batchTickerDuration: batchTime,
		batchTicker:         time.NewTicker(batchTime),
		metric:              &Metric{},
		messages:            make([]kafka.Message, 0, batchLimit),
		Writer:              writer,
		batchLimit:          batchLimit,
		dcpCheckpointCommit: dcpCheckpointCommit,
		batchBytes:          batchBytes,
		sinkResponseHandler: sinkResponseHandler,
	}
	return batch
}

func (b *Batch) StartBatchTicker() {
	go func() {
		for {
			<-b.batchTicker.C
			b.FlushMessages()
		}
	}()
}

func (b *Batch) Close() {
	b.batchTicker.Stop()
	b.FlushMessages()
}

func (b *Batch) PrepareStartRebalancing() {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()

	b.isDcpRebalancing = true
	b.messages = b.messages[:0]
	b.currentMessageBytes = 0
}

func (b *Batch) PrepareEndRebalancing() {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()

	b.isDcpRebalancing = false
}

func (b *Batch) AddMessages(ctx *models.ListenerContext, messages []kafka.Message, eventTime time.Time, isLastChunk bool) {
	b.flushLock.Lock()
	if b.isDcpRebalancing {
		logger.Log.Error("could not add new message to batch while rebalancing")
		b.flushLock.Unlock()
		return
	}

	messageBytes := totalSizeOfMessages(messages)

	if len(b.messages) > 0 && (len(b.messages)+len(messages) >= b.batchLimit || b.currentMessageBytes+messageBytes >= b.batchBytes) {
		b.flushMessages()
	}

	b.messages = append(b.messages, messages...)
	b.currentMessageBytes += messageBytes
	if isLastChunk {
		ctx.Ack()
	}
	b.flushLock.Unlock()

	if isLastChunk {
		b.metric.KafkaConnectorLatency = time.Since(eventTime).Milliseconds()
	}
}

func (b *Batch) FlushMessages() {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()
	b.flushMessages()
}

// flushMessages performs the actual flush. Caller must hold flushLock.
func (b *Batch) flushMessages() {
	if b.isDcpRebalancing {
		return
	}
	if len(b.messages) > 0 {
		startedTime := time.Now()
		err := b.Writer.WriteMessages(context.Background(), b.messages...)

		if err != nil && b.sinkResponseHandler == nil {
			err = fmt.Errorf("batch producer flush error %v", err)
			logger.Log.Error("error while flush", "error", err)
			panic(err)
		}

		b.metric.BatchProduceLatency = time.Since(startedTime).Milliseconds()

		if b.sinkResponseHandler != nil {
			switch e := err.(type) {
			case nil:
				b.handleResponseSuccess()
			case kafka.WriteErrors:
				b.handleWriteError(e)
			case kafka.MessageTooLargeError:
				b.handleMessageTooLargeError(e)
			default:
				b.handleResponseError(e)
				logger.Log.Error("batch producer flush default error", "error", err)
			}
		}

		b.messages = b.messages[:0]
		b.currentMessageBytes = 0
		b.batchTicker.Reset(b.batchTickerDuration)
	}
	b.dcpCheckpointCommit()
}

func (b *Batch) handleWriteError(writeErrors kafka.WriteErrors) {
	for i := range writeErrors {
		if writeErrors[i] != nil {
			b.sinkResponseHandler.OnError(&gKafka.SinkResponseHandlerContext{
				Message: convertKafkaMessage(b.messages[i]),
				Err:     writeErrors[i],
			})
		} else {
			b.sinkResponseHandler.OnSuccess(&gKafka.SinkResponseHandlerContext{
				Message: convertKafkaMessage(b.messages[i]),
				Err:     nil,
			})
		}
	}
}

func (b *Batch) handleResponseError(err error) {
	for _, msg := range b.messages {
		b.sinkResponseHandler.OnError(&gKafka.SinkResponseHandlerContext{
			Message: convertKafkaMessage(msg),
			Err:     err,
		})
	}
}

func (b *Batch) handleResponseSuccess() {
	for _, msg := range b.messages {
		b.sinkResponseHandler.OnSuccess(&gKafka.SinkResponseHandlerContext{
			Message: convertKafkaMessage(msg),
			Err:     nil,
		})
	}
}

func (b *Batch) handleMessageTooLargeError(mTooLargeError kafka.MessageTooLargeError) {
	b.sinkResponseHandler.OnError(&gKafka.SinkResponseHandlerContext{
		Message: convertKafkaMessage(mTooLargeError.Message),
		Err:     mTooLargeError,
	})
}

func convertKafkaMessage(src kafka.Message) *message.KafkaMessage {
	return &message.KafkaMessage{
		Topic:     src.Topic,
		Headers:   src.Headers,
		Key:       src.Key,
		Value:     src.Value,
		EventTime: src.Time,
	}
}

func totalSizeOfMessages(messages []kafka.Message) int64 {
	var size int
	for _, m := range messages {
		headerSize := 0
		for _, header := range m.Headers {
			headerSize += 2 + len(header.Key)
			headerSize += len(header.Value)
		}
		size += 14 + (4 + len(m.Key)) + (4 + len(m.Value)) + headerSize
	}
	return int64(size)
}
