package main

import (
	"os"

	dcpkafka "github.com/Trendyol/go-dcp-kafka"
	"github.com/Trendyol/go-dcp-kafka/couchbase"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
	"github.com/rs/zerolog"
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

func createLogger() zerolog.Logger {
	zerolog.MessageFieldName = "ms"

	return zerolog.New(os.Stdout).
		Level(zerolog.InfoLevel).
		With().
		Timestamp().
		Logger()
}
