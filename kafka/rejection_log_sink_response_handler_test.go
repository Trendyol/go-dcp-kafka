package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/Trendyol/go-dcp-kafka/config"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
	"github.com/segmentio/kafka-go"
)

type stubKafkaClient struct {
	Client
	checkTopicsCalls int
	checkTopicsErr   error
}

func (s *stubKafkaClient) CheckTopics(_ []string) error {
	s.checkTopicsCalls++
	return s.checkTopicsErr
}

type fakeRejectionWriter struct {
	msgs []kafka.Message
	ctx  context.Context
	err  error
}

func (f *fakeRejectionWriter) WriteMessages(ctx context.Context, msgs ...kafka.Message) error {
	f.ctx = ctx
	if f.err != nil {
		return f.err
	}
	f.msgs = append(f.msgs, msgs...)
	return nil
}

func expectPanic(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic, got none")
		}
	}()
	fn()
}

func TestRejectionLogOnInit(t *testing.T) {
	var nilHandler *RejectionLogSinkResponseHandler
	nilHandler.OnInit(nil) // safe no-op

	h := NewRejectionLogSinkResponseHandler().(*RejectionLogSinkResponseHandler)
	expectPanic(t, func() { h.OnInit(nil) })
	expectPanic(t, func() { h.OnInit(&SinkResponseHandlerInitContext{KafkaClient: &stubKafkaClient{}}) })
	expectPanic(t, func() {
		h.OnInit(&SinkResponseHandlerInitContext{
			Config: config.Kafka{RejectionLog: config.RejectionLog{Topic: "dlq"}},
		})
	})

	stubErr := &stubKafkaClient{checkTopicsErr: errors.New("missing topic")}
	expectPanic(t, func() {
		h.OnInit(&SinkResponseHandlerInitContext{
			KafkaClient: stubErr,
			Config:      config.Kafka{RejectionLog: config.RejectionLog{Topic: "dlq"}},
		})
	})

	stubAuto := &stubKafkaClient{checkTopicsErr: errors.New("should not be called")}
	h.OnInit(&SinkResponseHandlerInitContext{
		KafkaClient: stubAuto,
		Config: config.Kafka{
			AllowAutoTopicCreation: true,
			RejectionLog:           config.RejectionLog{Topic: "  dlq  "},
		},
	})
	if stubAuto.checkTopicsCalls != 0 || h.Topic != "dlq" {
		t.Fatalf("unexpected auto-create init: calls=%d topic=%q", stubAuto.checkTopicsCalls, h.Topic)
	}

	stubOK := &stubKafkaClient{}
	h.OnInit(&SinkResponseHandlerInitContext{
		KafkaClient: stubOK,
		Config:      config.Kafka{RejectionLog: config.RejectionLog{Topic: "dlq", IncludeValue: true}, WriteTimeout: 5 * time.Second},
	})
	if stubOK.checkTopicsCalls != 1 {
		t.Fatalf("expected 1 CheckTopics call, got %d", stubOK.checkTopicsCalls)
	}
	h.OnSuccess(nil)
}

func TestRejectionLogOnError(t *testing.T) {
	uninit := &RejectionLogSinkResponseHandler{}
	expectPanic(t, func() { uninit.OnError(&SinkResponseHandlerContext{}) })

	fw := &fakeRejectionWriter{}
	h := &RejectionLogSinkResponseHandler{
		Topic:          "dlq",
		writerOverride: fw,
		Config: config.Kafka{
			RejectionLog: config.RejectionLog{Topic: "dlq", IncludeValue: true},
		},
	}

	// Nil context and nil message must warn and return without writing or panicking.
	h.OnError(nil)
	h.OnError(&SinkResponseHandlerContext{})
	if len(fw.msgs) != 0 {
		t.Fatalf("expected 0 writes for nil inputs, got %d", len(fw.msgs))
	}

	// Oversized UTF-8 value and credential-bearing error get sanitized and truncated safely.
	hugeErr := "dial http://admin:supersecret@broker:9092 failed: " + strings.Repeat("e", maxRejectionLogErrorBytes+100)
	hugeVal := strings.Repeat("ş", maxRejectionLogValueBytes/2+50)
	parentCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	h.OnError(&SinkResponseHandlerContext{
		Context: parentCtx,
		Message: &message.KafkaMessage{
			Topic:   "orders",
			Key:     []byte("k1"),
			Value:   []byte(hugeVal),
			Headers: []kafka.Header{{Key: "h", Value: []byte("v")}},
		},
		Err: errors.New(hugeErr),
	})

	if len(fw.msgs) != 1 || fw.msgs[0].Topic != "dlq" || string(fw.msgs[0].Key) != "k1" || len(fw.msgs[0].Headers) != 1 {
		t.Fatalf("unexpected written message: %+v", fw.msgs)
	}
	if _, hasDeadline := fw.ctx.Deadline(); !hasDeadline {
		t.Fatal("expected bounded timeout on rejection log write")
	}

	var decoded RejectionLog
	if err := json.Unmarshal(fw.msgs[0].Value, &decoded); err != nil {
		t.Fatalf("unmarshal rejection log: %v", err)
	}
	if strings.Contains(decoded.Error, "supersecret") {
		t.Fatalf("credential leaked in rejection log error")
	}
	if !strings.HasSuffix(decoded.Error, rejectionTruncatedIndicator) || !utf8.ValidString(decoded.Error) {
		t.Fatalf("expected UTF-8-safe truncated error")
	}
	if !strings.HasSuffix(decoded.Value, rejectionTruncatedIndicator) || !utf8.ValidString(decoded.Value) {
		t.Fatalf("expected UTF-8-safe truncated value")
	}

	// IncludeValue=false omits value and nil Err produces empty string.
	h.Config.RejectionLog.IncludeValue = false
	fw.msgs = nil
	h.OnError(&SinkResponseHandlerContext{
		Message: &message.KafkaMessage{Topic: "orders", Key: []byte("k2"), Value: []byte("pii")},
	})
	decoded = RejectionLog{}
	if err := json.Unmarshal(fw.msgs[0].Value, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Value != "" || decoded.Error != "" {
		t.Fatalf("expected empty value and error, got %+v", decoded)
	}

	// Writer error panics.
	fw.err = errors.New("broker down")
	expectPanic(t, func() {
		h.OnError(&SinkResponseHandlerContext{
			Message: &message.KafkaMessage{Topic: "orders", Key: []byte("k3")},
			Err:     errors.New("boom"),
		})
	})
}

func TestRejectionLogMarshaledPayloadBoundedUnderJSONEscaping(t *testing.T) {
	fw := &fakeRejectionWriter{}
	h := &RejectionLogSinkResponseHandler{
		Topic:          "dlq",
		writerOverride: fw,
		Config: config.Kafka{
			RejectionLog: config.RejectionLog{Topic: "dlq", IncludeValue: true},
		},
	}
	// Each control char '\x01' expands 6x to `\u0001` in JSON (400 KiB -> 2.4 MiB unshrunk).
	controlHeavy := strings.Repeat("\x01", 400*1024)
	h.OnError(&SinkResponseHandlerContext{
		Message: &message.KafkaMessage{
			Topic: "orders",
			Key:   []byte("k-esc"),
			Value: []byte(controlHeavy),
		},
		Err: errors.New("message size too large"),
	})
	if len(fw.msgs) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(fw.msgs))
	}
	if len(fw.msgs[0].Value) > maxRejectionLogPayloadBytes {
		t.Fatalf("marshaled rejection log exceeded ceiling: %d > %d", len(fw.msgs[0].Value), maxRejectionLogPayloadBytes)
	}
	if got := len(truncateString(strings.Repeat("a", 100), 50)); got > 50 {
		t.Fatalf("truncateString exceeded maxBytes: %d > 50", got)
	}
	if got := len(truncateString(strings.Repeat("a", 100), 5)); got > 5 {
		t.Fatalf("truncateString small maxBytes exceeded: %d > 5", got)
	}
	if got := truncateString("abc", 0); got != "" {
		t.Fatalf("expected empty string for maxBytes=0, got %q", got)
	}
	// Multi-byte UTF-8 boundary truncation for both small (<= indicator) and large maxBytes.
	euro := strings.Repeat("€", 10) // 3 bytes each
	smallCut := truncateString(euro, 5)
	if !utf8.ValidString(smallCut) || len(smallCut) > 5 {
		t.Fatalf("invalid small UTF-8 truncation: %q", smallCut)
	}
	largeCut := truncateString(strings.Repeat("€", 30), len(rejectionTruncatedIndicator)+5)
	if !utf8.ValidString(largeCut) || !strings.HasSuffix(largeCut, rejectionTruncatedIndicator) {
		t.Fatalf("invalid large UTF-8 truncation: %q", largeCut)
	}

	// OnSuccess/OnBeforeProduce/OnAfterProduce are safe no-ops; BatchItem.MarkSkipped handles nil safely.
	h.OnSuccess(&SinkResponseHandlerContext{})
	h.OnBeforeProduce(&SinkResponseHandlerProduceContext{})
	h.OnAfterProduce(&SinkResponseHandlerProduceContext{})
	var nilItem *BatchItem
	nilItem.MarkSkipped()
	item := &BatchItem{Message: &message.KafkaMessage{Topic: "orders"}}
	item.MarkSkipped()
	if !item.IsSkipped {
		t.Fatal("expected BatchItem.MarkSkipped to set IsSkipped=true")
	}
	if h.writeTimeout() != defaultRejectionLogTimeout {
		t.Fatalf("expected default writeTimeout, got %v", h.writeTimeout())
	}
	h.Config.WriteTimeout = 7 * time.Second
	if h.writeTimeout() != 7*time.Second {
		t.Fatalf("expected configured writeTimeout 7s, got %v", h.writeTimeout())
	}

	// context.Canceled from writer remains unwrap-compatible when OnError panics.
	fw.err = context.Canceled
	func() {
		defer func() {
			r := recover()
			err, ok := r.(error)
			if !ok || !errors.Is(err, context.Canceled) {
				t.Fatalf("expected panic wrapping context.Canceled, got %T %v", r, r)
			}
		}()
		h.OnError(&SinkResponseHandlerContext{
			Message: &message.KafkaMessage{Topic: "orders", Key: []byte("k-cancel")},
			Err:     errors.New("canceled"),
		})
	}()

	// marshalBoundedRejectionLog breaks cleanly when limit hits 0 (e.g. huge Key/Error).
	oversized := RejectionLog{
		Topic: "t",
		Error: strings.Repeat("e", maxRejectionLogPayloadBytes),
		Value: "tiny",
	}
	if _, err := marshalBoundedRejectionLog(oversized); err != nil {
		t.Fatalf("unexpected marshal error: %v", err)
	}

	okCnt, errCnt, truncCnt := h.SnapshotRejectionMetrics()
	if okCnt != 1 || errCnt != 1 || truncCnt != 1 {
		t.Fatalf("expected rejection metrics ok=1 err=1 trunc=1, got ok=%d err=%d trunc=%d", okCnt, errCnt, truncCnt)
	}
	var nilHandler *RejectionLogSinkResponseHandler
	if a, b, c := nilHandler.SnapshotRejectionMetrics(); a != 0 || b != 0 || c != 0 {
		t.Fatalf("expected zero metrics from nil handler, got %d/%d/%d", a, b, c)
	}
}

func TestRejectionLogBoundsOversizedKeyHeadersAndShutdownSentinel(t *testing.T) {
	fw := &fakeRejectionWriter{}
	h := &RejectionLogSinkResponseHandler{
		Topic: "dlq",
		Config: config.Kafka{
			RejectionLog: config.RejectionLog{Topic: "dlq", IncludeValue: true},
		},
		writerOverride: fw,
	}

	hugeHeaders := make([]kafka.Header, 0, 16)
	for range 16 {
		hugeHeaders = append(hugeHeaders, kafka.Header{
			Key:   "x-big",
			Value: bytes.Repeat([]byte("h"), 16*1024),
		})
	}
	h.OnError(&SinkResponseHandlerContext{
		Context: context.Background(),
		Message: &message.KafkaMessage{
			Topic:   "orders",
			Key:     bytes.Repeat([]byte("k"), 64*1024),
			Value:   bytes.Repeat([]byte("v"), 512*1024),
			Headers: hugeHeaders,
		},
		Err: errors.New(strings.Repeat("e", 64*1024)),
	})
	if len(fw.msgs) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(fw.msgs))
	}
	msg := fw.msgs[0]
	headerBytes := 0
	for _, hdr := range msg.Headers {
		headerBytes += rejectionHeaderWireSize(hdr)
	}
	est := estimateRejectionRecordBytes(len(msg.Key), len(msg.Value), len(msg.Headers), headerBytes)
	if est > maxRejectionLogRecordBytes {
		t.Fatalf("expected bounded DLQ record <= %d bytes, got %d", maxRejectionLogRecordBytes, est)
	}
	okCnt, errCnt, truncCnt := h.SnapshotRejectionMetrics()
	if okCnt != 1 || errCnt != 0 || truncCnt != 1 {
		t.Fatalf("expected ok=1 err=0 trunc=1, got %d/%d/%d", okCnt, errCnt, truncCnt)
	}

	// Canceled parent context with kafka.WriteErrors preserves %w sentinel without bumping errorTotal.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	fw.err = kafka.WriteErrors{context.DeadlineExceeded}
	func() {
		defer func() {
			r := recover()
			err, ok := r.(error)
			if !ok || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected panic wrapping context.DeadlineExceeded, got %T %v", r, r)
			}
		}()
		h.OnError(&SinkResponseHandlerContext{
			Context: canceledCtx,
			Message: &message.KafkaMessage{Topic: "orders", Key: []byte("k")},
			Err:     errors.New("write failed"),
		})
	}()
	_, errCntAfter, _ := h.SnapshotRejectionMetrics()
	if errCntAfter != 0 {
		t.Fatalf("expected errorTotal unchanged on canceled parent ctx, got %d", errCntAfter)
	}
}
