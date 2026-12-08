package producer

import (
	"errors"
	"fmt"
	"time"

	"github.com/Trendyol/go-dcp-kafka/config"
	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"github.com/segmentio/kafka-go"
)

type Metric struct {
	KafkaConnectorLatency int64
	BatchProduceLatency   int64
}

type Producer struct {
	ProducerBatch *Batch
}

func NewProducer(kafkaClient gKafka.Client,
	cfg *config.Connector,
	dcpCheckpointCommit func(),
	sinkResponseHandler gKafka.SinkResponseHandler,
	completionHandler func(messages []kafka.Message, err error),
) (Producer, error) {
	if kafkaClient == nil {
		return Producer{}, errors.New("producer: kafka client cannot be nil")
	}
	if cfg == nil {
		return Producer{}, errors.New("producer: config cannot be nil")
	}

	batchBytes, err := config.ParseProducerBatchBytes(cfg.Kafka.ProducerBatchBytes)
	if err != nil {
		return Producer{}, fmt.Errorf("producer: %w", err)
	}

	writer := kafkaClient.Producer(completionHandler)
	var handlerWriter *kafka.Writer

	if sinkResponseHandler != nil {
		// Give SinkResponseHandler its own writer (without the main completionHandler
		// and with BatchSize=1) so concurrent OnError calls cannot coalesce oversized
		// dead-letter payloads or contend with the exclusive slot-0 batch writer.
		handlerWriter = kafkaClient.Producer(nil)
		if handlerWriter != nil {
			handlerWriter.BatchSize = 1
		}
		succeeded := false
		defer func() {
			if !succeeded {
				if handlerWriter != nil {
					_ = handlerWriter.Close()
				}
				if writer != nil {
					_ = writer.Close()
				}
			}
		}()
		sinkResponseHandler.OnInit(&gKafka.SinkResponseHandlerInitContext{
			Config:      cfg.Kafka.Clone(),
			KafkaClient: kafkaClient,
			Writer:      handlerWriter,
		})
		succeeded = true
	}

	var commitTickerDuration time.Duration
	if cfg.Kafka.BatchCommitTickerDuration != nil {
		commitTickerDuration = *cfg.Kafka.BatchCommitTickerDuration
	}

	batch := newBatch(
		cfg.Kafka.ProducerBatchTickerDuration,
		commitTickerDuration,
		writer,
		cfg.Kafka.ProducerBatchSize,
		batchBytes,
		cfg.Kafka.ConcurrentRequest,
		dcpCheckpointCommit,
		sinkResponseHandler,
	)
	batch.handlerWriter = handlerWriter
	batch.finiteMode = cfg.Dcp.Dcp.Mode == dcpConfig.DcpModeFinite
	if dc, ok := kafkaClient.(interface{ CancelDial() }); ok {
		batch.cancelDial = dc.CancelDial
	}
	if batch.concurrentRequest > 1 {
		batch.writerFactory = func() *kafka.Writer {
			return kafkaClient.Producer(completionHandler)
		}
	}

	return Producer{
		ProducerBatch: batch,
	}, nil
}

func (p *Producer) StartBatch() {
	if p == nil || p.ProducerBatch == nil {
		return
	}
	p.ProducerBatch.StartBatchTicker()
}

func (p *Producer) StartCommitLoop() {
	if p == nil || p.ProducerBatch == nil {
		return
	}
	p.ProducerBatch.StartCommitLoop()
}

func (p *Producer) Produce(
	ctx *models.ListenerContext,
	eventTime time.Time,
	messages []kafka.Message,
	isLastChunk bool,
) {
	if p == nil || p.ProducerBatch == nil {
		return
	}
	p.ProducerBatch.AddMessages(ctx, messages, eventTime, isLastChunk)
}

func (p *Producer) ProcessBatch(
	count int,
	mapAt func(i int) (time.Time, []kafka.Message),
	ackFn func(),
	commitFn func(),
) {
	if p == nil || p.ProducerBatch == nil {
		return
	}
	p.ProducerBatch.ProcessBatch(count, mapAt, ackFn, commitFn)
}

func (p *Producer) Close() error {
	if p == nil || p.ProducerBatch == nil {
		return nil
	}
	p.ProducerBatch.Close()
	return p.ProducerBatch.closeWriter()
}

func (p *Producer) GetMetric() *Metric {
	if p == nil || p.ProducerBatch == nil {
		return &Metric{}
	}
	return p.ProducerBatch.GetMetricSnapshot()
}

func (p *Producer) SnapshotMetrics() MetricSnapshot {
	if p == nil || p.ProducerBatch == nil {
		return MetricSnapshot{}
	}
	return p.ProducerBatch.SnapshotMetrics()
}

// RecordDCPEvents adds DCP event kind and mapper-skipped counts to producer metrics.
func (p *Producer) RecordDCPEvents(mutations, deletions, expirations, skipped uint64) {
	if p == nil || p.ProducerBatch == nil {
		return
	}
	p.ProducerBatch.RecordDCPEvents(mutations, deletions, expirations, skipped)
}

// RecordMapperDuration observes micro-batch mapping execution time.
func (p *Producer) RecordMapperDuration(d time.Duration) {
	if p == nil || p.ProducerBatch == nil {
		return
	}
	p.ProducerBatch.RecordMapperDuration(d)
}

func (p *Producer) Drain() {
	if p == nil || p.ProducerBatch == nil {
		return
	}
	p.ProducerBatch.Drain()
}

func (p *Producer) DrainErr() any {
	if p == nil || p.ProducerBatch == nil {
		return nil
	}
	return p.ProducerBatch.DrainErr()
}

func (p *Producer) TakeFatalErr() any {
	if p == nil || p.ProducerBatch == nil {
		return nil
	}
	return p.ProducerBatch.TakeFatalErr()
}

func (p *Producer) FlushPendingCommit() {
	if p == nil || p.ProducerBatch == nil {
		return
	}
	p.ProducerBatch.FlushPendingCommit()
}

func (p *Producer) MarkShuttingDown() {
	if p == nil || p.ProducerBatch == nil {
		return
	}
	p.ProducerBatch.MarkShuttingDown()
}

func (p *Producer) IsShuttingDown() bool {
	return p != nil && p.ProducerBatch != nil && p.ProducerBatch.IsShuttingDown()
}

func (p *Producer) SetStopping(stopping bool) {
	if p == nil || p.ProducerBatch == nil {
		return
	}
	p.ProducerBatch.SetStopping(stopping)
}

func (p *Producer) IsStopping() bool {
	return p != nil && p.ProducerBatch != nil && p.ProducerBatch.IsStopping()
}

func (p *Producer) SetForceCommit(force bool) {
	if p == nil || p.ProducerBatch == nil {
		return
	}
	p.ProducerBatch.SetForceCommit(force)
}

func (p *Producer) Cancel() {
	if p == nil || p.ProducerBatch == nil {
		return
	}
	p.ProducerBatch.Cancel()
}

func (p *Producer) IsClosed() bool {
	return p == nil || p.ProducerBatch == nil || p.ProducerBatch.IsClosed()
}
