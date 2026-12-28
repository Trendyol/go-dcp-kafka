# How to Create a New Connector

If you want to create a new connector that streams mutations from Couchbase to Kafka, you can use the `go-dcp-kafka` library.
This library provides a simple and flexible way to implement connectors that can be customized to your needs.

## Step 1: Installing the Library

```bash
go get github.com/Trendyol/go-dcp-kafka
```

## Step 2: Implementing the Mapper

The mapper function takes a `couchbase.Event` and returns a slice of `message.KafkaMessage` values (return `nil` to discard an event).

```go
package main

import (
	"github.com/Trendyol/go-dcp-kafka/couchbase"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
)

func mapper(event couchbase.Event) []message.KafkaMessage {
	if !event.IsMutated {
		return nil
	}
	return []message.KafkaMessage{
		{
			Headers: nil,
			Key:     event.Key,
			Value:   event.Value,
		},
	}
}
```

For batched enrichment or external lookups across a whole micro-batch, use `SetBatchMapper` instead.

## Step 3: Implementing the SinkResponseHandler (Optional)

```go
type sinkResponseHandler struct{}

func (s *sinkResponseHandler) OnInit(_ *kafka.SinkResponseHandlerInitContext) {}

func (s *sinkResponseHandler) OnBeforeProduce(_ *kafka.SinkResponseHandlerProduceContext) {}

func (s *sinkResponseHandler) OnAfterProduce(_ *kafka.SinkResponseHandlerProduceContext) {}

func (s *sinkResponseHandler) OnSuccess(ctx *kafka.SinkResponseHandlerContext) {
	fmt.Printf("OnSuccess %s\n", string(ctx.Message.Value))
}

func (s *sinkResponseHandler) OnError(ctx *kafka.SinkResponseHandlerContext) {
	fmt.Printf("OnError %s: %v\n", string(ctx.Message.Key), ctx.Err)
}
```

## Step 4: Configuring the Connector

Provide a YAML configuration file (see [simple/config.yml](simple/config.yml) and [go-dcp configuration](https://github.com/Trendyol/go-dcp#configuration)) or a `*config.Connector` struct:

```go
connector, err := dcpkafka.NewConnectorBuilder("config.yml").
	SetMapper(mapper).
	SetSinkResponseHandler(&sinkResponseHandler{}).
	Build()
if err != nil {
	panic(err)
}
```

## Step 5: Starting and Closing the Connector

```go
defer connector.Close()
connector.Start()
```

## Building Example Docker Images

All example Dockerfiles expect the repository root as the build context (because each `example/*/go.mod` references the local root module via `replace`):

```bash
docker build -f example/simple/Dockerfile .
```

## Monitoring

The connector exposes healthchecks and Prometheus metrics on `/metrics` (including `cbgo_kafka_connector_*`, `go-dcp` metrics, and `prometheus.DefaultGatherer`). See [grafana/docker-compose.yml](grafana/docker-compose.yml) for a ready-to-run stack.
