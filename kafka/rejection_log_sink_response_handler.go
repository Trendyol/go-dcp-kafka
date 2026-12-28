package kafka

import (
	"context"
	"errors"
	"fmt"
	"math/bits"
	"net"
	"os"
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
	maxRejectionLogKeyBytes     = 16 * 1024
	maxRejectionLogHeadersBytes = 32 * 1024
	maxRejectionLogPayloadBytes = 900 * 1024 // JSON value ceiling below Kafka's 1,048,588-byte default message.max.bytes
	maxRejectionLogRecordBytes  = 960 * 1024 // total RecordBatch v2 ceiling (key + headers + JSON value + framing)
	rejectionBatchHeaderBytes   = 61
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

func (r *RejectionLogSinkResponseHandler) OnBeforeProduce(_ *SinkResponseHandlerProduceContext) {
}

func (r *RejectionLogSinkResponseHandler) OnAfterProduce(_ *SinkResponseHandlerProduceContext) {
}

func extractShutdownSentinel(err error) error {
	if err == nil {
		return nil
	}
	var writeErrors kafka.WriteErrors
	if errors.As(err, &writeErrors) && len(writeErrors) > 0 {
		var sentinel error
		for _, we := range writeErrors {
			if we == nil {
				continue
			}
			s := extractSingleShutdownSentinel(we)
			if s == nil {
				return nil
			}
			if sentinel == nil {
				sentinel = s
			}
		}
		return sentinel
	}
	return extractSingleShutdownSentinel(err)
}

func extractSingleShutdownSentinel(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	case errors.Is(err, os.ErrDeadlineExceeded):
		return os.ErrDeadlineExceeded
	case errors.Is(err, net.ErrClosed):
		return net.ErrClosed
	default:
		return nil
	}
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
	if wasTruncated, err := r.publishToKafka(ctx, rejectionLog, truncated); err != nil {
		sentinel := extractShutdownSentinel(err)
		parentCanceled := ctx.Context != nil && ctx.Context.Err() != nil
		if !parentCanceled {
			r.errorTotal.Add(1)
		}
		if wasTruncated && !parentCanceled {
			r.truncatedTotal.Add(1)
		}
		safeErr := config.SanitizeURLCredentialsInText(err.Error())
		logger.Log.Error("failed to publish rejection log", "error", safeErr)
		if sentinel != nil {
			panic(fmt.Errorf("%s: %w", safeErr, sentinel))
		}
		if parentCanceled {
			panic(fmt.Errorf("%s: %w", safeErr, ctx.Context.Err()))
		}
		panic(errors.New(safeErr))
	} else if wasTruncated {
		r.truncatedTotal.Add(1)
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

	key := ctx.Message.Key
	if len(key) > maxRejectionLogKeyBytes {
		key = key[:maxRejectionLogKeyBytes]
		truncated = true
	}

	rejectionLog := RejectionLog{
		Topic: ctx.Message.Topic,
		Key:   key,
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

func rejectionVarIntBytes(v int64) int {
	u := uint64((v << 1) ^ (v >> 63))
	return (bits.Len64(u|1) + 6) / 7
}

func rejectionHeaderWireSize(h kafka.Header) int {
	return rejectionVarIntBytes(int64(len(h.Key))) + len(h.Key) +
		rejectionVarIntBytes(int64(len(h.Value))) + len(h.Value)
}

func boundRejectionHeaders(headers []kafka.Header, maxBytes int) ([]kafka.Header, int, bool) {
	if len(headers) == 0 {
		return nil, 0, false
	}
	out := make([]kafka.Header, 0, len(headers))
	used := 0
	truncated := false
	for _, h := range headers {
		sz := rejectionHeaderWireSize(h)
		if used+sz > maxBytes {
			truncated = true
			break
		}
		out = append(out, h)
		used += sz
	}
	return out, used, truncated
}

func estimateRejectionRecordBytes(keyLen, valLen, headerCount, headerBytes int) int {
	body := 1 + 10 + 5 +
		rejectionVarIntBytes(int64(keyLen)) + keyLen +
		rejectionVarIntBytes(int64(valLen)) + valLen +
		rejectionVarIntBytes(int64(headerCount)) + headerBytes
	return rejectionBatchHeaderBytes + rejectionVarIntBytes(int64(body)) + body
}

func marshalBoundedRejectionLog(rejectionLog RejectionLog) ([]byte, error) {
	b, _, err := marshalBoundedRejectionLogCeiling(rejectionLog, maxRejectionLogPayloadBytes)
	return b, err
}

func shrinkRejectionField(field *string, rejectionLog *RejectionLog, ceiling int) ([]byte, bool, error) {
	logBytes, err := jsoniter.Marshal(*rejectionLog)
	if err != nil {
		return nil, false, fmt.Errorf("failed to marshal rejection log: %w", err)
	}
	if len(logBytes) <= ceiling || *field == "" {
		return logBytes, false, nil
	}
	limit := len(*field) / 2
	for len(logBytes) > ceiling {
		*field = truncateString(*field, limit)
		logBytes, err = jsoniter.Marshal(*rejectionLog)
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

func marshalBoundedRejectionLogCeiling(rejectionLog RejectionLog, ceiling int) ([]byte, bool, error) {
	if ceiling < 0 {
		ceiling = 0
	}
	logBytes, shrunkVal, err := shrinkRejectionField(&rejectionLog.Value, &rejectionLog, ceiling)
	if err != nil || len(logBytes) <= ceiling {
		return logBytes, shrunkVal, err
	}
	logBytes, shrunkErr, err := shrinkRejectionField(&rejectionLog.Error, &rejectionLog, ceiling)
	if err != nil || len(logBytes) <= ceiling {
		return logBytes, shrunkVal || shrunkErr, err
	}
	shrunkKey := false
	for len(logBytes) > ceiling && len(rejectionLog.Key) > 0 {
		rejectionLog.Key = rejectionLog.Key[:len(rejectionLog.Key)/2]
		shrunkKey = true
		logBytes, err = jsoniter.Marshal(rejectionLog)
		if err != nil {
			return nil, true, fmt.Errorf("failed to marshal rejection log: %w", err)
		}
	}
	return logBytes, shrunkVal || shrunkErr || shrunkKey, nil
}

func (r *RejectionLogSinkResponseHandler) publishToKafka(
	ctx *SinkResponseHandlerContext,
	rejectionLog RejectionLog,
	alreadyTruncated bool,
) (bool, error) {
	truncated := alreadyTruncated
	headers, headerBytes, hdrTrunc := boundRejectionHeaders(ctx.Message.Headers, maxRejectionLogHeadersBytes)
	if hdrTrunc {
		truncated = true
	}

	overhead := estimateRejectionRecordBytes(len(rejectionLog.Key), 0, len(headers), headerBytes)
	valueCeiling := min(maxRejectionLogPayloadBytes, max(maxRejectionLogRecordBytes-overhead, 0))
	logBytes, shrunk, err := marshalBoundedRejectionLogCeiling(rejectionLog, valueCeiling)
	if err != nil {
		return truncated, err
	}
	if shrunk {
		truncated = true
	}
	// If key + headers + JSON still exceed total record budget, drop headers first and re-fit.
	if estimateRejectionRecordBytes(len(rejectionLog.Key), len(logBytes), len(headers), headerBytes) > maxRejectionLogRecordBytes &&
		len(headers) > 0 {
		headers = nil
		truncated = true
		overhead = estimateRejectionRecordBytes(len(rejectionLog.Key), 0, 0, 0)
		valueCeiling = min(maxRejectionLogPayloadBytes, max(maxRejectionLogRecordBytes-overhead, 0))
		logBytes, _, err = marshalBoundedRejectionLogCeiling(rejectionLog, valueCeiling)
		if err != nil {
			return truncated, err
		}
	}

	kafkaMessage := kafka.Message{
		Topic:   r.Topic,
		Key:     rejectionLog.Key,
		Value:   logBytes,
		Headers: headers,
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
		return truncated, fmt.Errorf("failed to write Kafka message: %w", err)
	}

	return truncated, nil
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
