package kafka

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-kafka/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/segmentio/kafka-go"
)

func TestProducer(t *testing.T) {
	var logBuf bytes.Buffer
	logger.Set(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))

	mockConfig := config.Connector{
		Kafka: config.Kafka{
			Brokers:                []string{"localhost:9092"},
			ProducerBatchSize:      10,
			ProducerMaxAttempts:    5,
			ReadTimeout:            time.Second,
			WriteTimeout:           time.Second,
			RequiredAcks:           1,
			AllowAutoTopicCreation: true,
		},
	}

	client := &client{config: &mockConfig}

	completionHandler := func(messages []kafka.Message, err error) {
		if err != nil {
			logger.Log.Error("message produce failed", "error", err)
			return
		}
		for _, msg := range messages {
			logger.Log.Debug("message produce success", "message", msg.WriterData)
		}
	}

	writer := client.Producer(completionHandler)

	t.Run("Completion callback should log success message", func(t *testing.T) {
		logBuf.Reset()
		messages := []kafka.Message{
			{WriterData: "message 1"},
		}

		writer.Completion(messages, nil)

		got := logBuf.String()
		if !strings.Contains(got, "message produce success") || !strings.Contains(got, "message 1") {
			t.Errorf("Expected debug log with success and message 1, got: %s", got)
		}
	})

	t.Run("Completion callback should log error message", func(t *testing.T) {
		logBuf.Reset()
		writer.Completion(nil, errors.New("some error occurred"))

		got := logBuf.String()
		if !strings.Contains(got, "message produce failed") || !strings.Contains(got, "some error occurred") {
			t.Errorf("Expected error log with failure and error detail, got: %s", got)
		}
	})
}
