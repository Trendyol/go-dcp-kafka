package main

import (
	"log/slog"
	"os"

	dcpkafka "github.com/Trendyol/go-dcp-kafka"
	"github.com/Trendyol/go-dcp-kafka/couchbase"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
)

func mapper(event couchbase.Event) []message.KafkaMessage {
	// return nil if you wish to discard the event
	return []message.KafkaMessage{
		{
			Headers: nil,
			Key:     event.Key,
			Value:   event.Value,
		},
	}
}

func main() {
	logger := createLogger()

	c, err := dcpkafka.NewConnectorBuilder("config.yml").
		SetMapper(mapper).
		SetLogger(logger).
		Build()
	if err != nil {
		panic(err)
	}

	defer c.Close()
	c.Start()
}

func createLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.MessageKey {
				a.Key = "ms"
			}
			return a
		},
	}))
}
