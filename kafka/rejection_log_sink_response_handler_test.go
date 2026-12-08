package kafka

import (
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
}
