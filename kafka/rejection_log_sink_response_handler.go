package kafka

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp-kafka/config"
	"github.com/Trendyol/go-dcp/logger"
	jsoniter "github.com/json-iterator/go"
	"github.com/segmentio/kafka-go"
)

const (
	defaultRejectionLogTimeout  = 30 * time.Second
	maxRejectionLogErrorBytes   = 64 * 1024
	maxRejectionLogValueBytes   = 512 * 1024
	maxRejectionLogPayloadBytes = 900 * 1024 // leaves headroom below Kafka's 1,048,588-byte default message.max.bytes
	rejectionTruncatedIndicator = "...(truncated)"
)

type rejectionWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
}

// RejectionLogSinkResponseHandler persists rejected Kafka messages to a
// configured dead-letter topic. When IncludeValue is enabled, payloads may
// contain PII or sensitive fields — ensure the rejection topic enforces proper
// access controls and retention policies.
type RejectionLogSinkResponseHandler struct {
	KafkaClient    Client
	Writer         *kafka.Writer
	writerOverride rejectionWriter
	Topic          string
	Config         config.Kafka
	successTotal   atomic.Uint64
	errorTotal     atomic.Uint64
	truncatedTotal atomic.Uint64
}

// SnapshotRejectionMetrics returns cumulative dead-letter publish outcomes and
// truncation counts without resetting counters.
func (r *RejectionLogSinkResponseHandler) SnapshotRejectionMetrics() (success, errCount, truncated uint64) {
	if r == nil {
		return 0, 0, 0
	}
	return r.successTotal.Load(), r.errorTotal.Load(), r.truncatedTotal.Load()
}

func (r *RejectionLogSinkResponseHandler) OnInit(ctx *SinkResponseHandlerInitContext) {
	if r == nil {
		return
	}
	if ctx == nil {
		err := errors.New("rejection log handler: init context cannot be nil")
		logger.Log.Error("error initializing rejection log handler", "error", err)
		panic(err)
	}
	topic := strings.TrimSpace(ctx.Config.RejectionLog.Topic)
	if topic == "" {
		err := errors.New("rejection log handler: rejectionLog.topic cannot be empty")
		logger.Log.Error("error initializing rejection log handler", "error", err)
		panic(err)
	}
	if ctx.KafkaClient == nil {
		err := errors.New("rejection log handler: kafka client cannot be nil")
		logger.Log.Error("error initializing rejection log handler", "error", err)
		panic(err)
	}

	r.Config = ctx.Config.Clone()
	r.KafkaClient = ctx.KafkaClient
	r.Writer = ctx.Writer
	r.Topic = topic

	if !ctx.Config.AllowAutoTopicCreation {
		if err := r.KafkaClient.CheckTopics([]string{r.Topic}); err != nil {
			safeErr := config.SanitizeURLCredentialsInText(err.Error())
			logger.Log.Error("error while rejection topic exist request", "error", safeErr)
			panic(errors.New(safeErr))
		}
	}
}

func (r *RejectionLogSinkResponseHandler) OnSuccess(_ *SinkResponseHandlerContext) {
}

func (r *RejectionLogSinkResponseHandler) OnError(ctx *SinkResponseHandlerContext) {
	if r == nil || (r.writerOverride == nil && r.Writer == nil) || strings.TrimSpace(r.Topic) == "" {
		err := errors.New("rejection log handler: not initialized")
		logger.Log.Error("failed to publish rejection log", "error", err)
		panic(err)
	}
	if ctx == nil || ctx.Message == nil {
		logger.Log.Warn("rejection log handler: skipping nil error context or message")
		return
	}

	rejectionLog, truncated := r.buildRejectionLog(ctx)
	if truncated {
		r.truncatedTotal.Add(1)
	}
	if err := r.publishToKafka(ctx, rejectionLog, truncated); err != nil {
		r.errorTotal.Add(1)
		safeErr := config.SanitizeURLCredentialsInText(err.Error())
		logger.Log.Error("failed to publish rejection log", "error", safeErr)
		if errors.Is(err, context.Canceled) {
			panic(fmt.Errorf("%s: %w", safeErr, context.Canceled))
		}
		panic(errors.New(safeErr))
	}
	r.successTotal.Add(1)
}

func (r *RejectionLogSinkResponseHandler) buildRejectionLog(ctx *SinkResponseHandlerContext) (RejectionLog, bool) {
	errMsg := ""
	truncated := false
	if ctx.Err != nil {
		sanitized := config.SanitizeURLCredentialsInText(ctx.Err.Error())
		errMsg = truncateString(sanitized, maxRejectionLogErrorBytes)
		if len(sanitized) > maxRejectionLogErrorBytes {
			truncated = true
		}
	}

	rejectionLog := RejectionLog{
		Topic: ctx.Message.Topic,
		Key:   ctx.Message.Key,
		Error: errMsg,
	}

	if r.Config.RejectionLog.IncludeValue {
		rawVal := string(ctx.Message.Value)
		rejectionLog.Value = truncateString(rawVal, maxRejectionLogValueBytes)
		if len(rawVal) > maxRejectionLogValueBytes {
			truncated = true
		}
	}

	return rejectionLog, truncated
}

func (r *RejectionLogSinkResponseHandler) writeTimeout() time.Duration {
	if r.Config.WriteTimeout > 0 {
		return r.Config.WriteTimeout
	}
	return defaultRejectionLogTimeout
}

func marshalBoundedRejectionLog(rejectionLog RejectionLog) ([]byte, error) {
	b, _, err := marshalBoundedRejectionLogTracked(rejectionLog)
	return b, err
}

func marshalBoundedRejectionLogTracked(rejectionLog RejectionLog) ([]byte, bool, error) {
	logBytes, err := jsoniter.Marshal(rejectionLog)
	if err != nil {
		return nil, false, fmt.Errorf("failed to marshal rejection log: %w", err)
	}
	if len(logBytes) <= maxRejectionLogPayloadBytes || rejectionLog.Value == "" {
		return logBytes, false, nil
	}
	// JSON escaping (e.g., control chars -> \u00XX) can expand Value past Kafka's
	// message size limit; shrink Value monotonically until payload fits the ceiling.
	limit := len(rejectionLog.Value) / 2
	for len(logBytes) > maxRejectionLogPayloadBytes {
		rejectionLog.Value = truncateString(rejectionLog.Value, limit)
		logBytes, err = jsoniter.Marshal(rejectionLog)
		if err != nil {
			return nil, true, fmt.Errorf("failed to marshal rejection log: %w", err)
		}
		if limit == 0 {
			break
		}
		limit /= 2
	}
	return logBytes, true, nil
}

func (r *RejectionLogSinkResponseHandler) publishToKafka(
	ctx *SinkResponseHandlerContext,
	rejectionLog RejectionLog,
	alreadyTruncated bool,
) error {
	origValueLen := len(rejectionLog.Value)
	logBytes, shrunk, err := marshalBoundedRejectionLogTracked(rejectionLog)
	if err != nil {
		return err
	}
	if shrunk && !alreadyTruncated && origValueLen > 0 {
		r.truncatedTotal.Add(1)
	}

	kafkaMessage := kafka.Message{
		Topic:   r.Topic,
		Key:     rejectionLog.Key,
		Value:   logBytes,
		Headers: ctx.Message.Headers,
	}

	parentCtx := ctx.Context
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	reqCtx, cancel := context.WithTimeout(parentCtx, r.writeTimeout())
	defer cancel()

	var w rejectionWriter = r.Writer
	if r.writerOverride != nil {
		w = r.writerOverride
	}
	if err := w.WriteMessages(reqCtx, kafkaMessage); err != nil {
		return fmt.Errorf("failed to write Kafka message: %w", err)
	}

	return nil
}

func truncateString(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= len(rejectionTruncatedIndicator) {
		cut := maxBytes
		for cut > 0 && (s[cut]&0xc0) == 0x80 {
			cut--
		}
		return s[:cut]
	}
	cut := maxBytes - len(rejectionTruncatedIndicator)
	for cut > 0 && (s[cut]&0xc0) == 0x80 {
		cut--
	}
	return s[:cut] + rejectionTruncatedIndicator
}

func NewRejectionLogSinkResponseHandler() SinkResponseHandler {
	return &RejectionLogSinkResponseHandler{}
}

type RejectionLog struct {
	Topic string
	Value string
	Error string
	Key   []byte
}
