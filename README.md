# Go Dcp Kafka

[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Trendyol/go-dcp-kafka/badge)](https://scorecard.dev/viewer/?uri=github.com/Trendyol/go-dcp-kafka) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Trendyol/go-dcp-kafka/badges/coverage.json)](https://github.com/Trendyol/go-dcp-kafka/actions/workflows/build.yml) [![Go Reference](https://pkg.go.dev/badge/github.com/Trendyol/go-dcp-kafka.svg)](https://pkg.go.dev/github.com/Trendyol/go-dcp-kafka) [![Go Report Card](https://goreportcard.com/badge/github.com/Trendyol/go-dcp-kafka)](https://goreportcard.com/report/github.com/Trendyol/go-dcp-kafka)

Go alternative to [Kafka Connect Couchbase](https://github.com/couchbase/kafka-connect-couchbase), powered by [go-dcp](https://github.com/Trendyol/go-dcp) (`BatchConsumer`, at-least-once checkpoints).

Migrating from Java `kafka-connect-couchbase` without a full refeed? See the [migration guide](docs/migration-from-kafka-connect-couchbase.md).

## Features

* **Higher throughput, fraction of the memory** (see [Benchmarks](#benchmarks)).
* **Pipelined concurrent produces** (`concurrentRequest: 4`) preserving per-`(topic, key)` ordering and FIFO offset acknowledgment.
* **Flexible mapping & fan-out**: per-event `Mapper` or batch-level `SetBatchMapper`, custom key/headers/topic override, timestamp forwarding, and automatic size/byte chunking.
* **Full DCP event support**: mutations, deletions (with body bytes when present), expirations, and multi-scope mappings (`scope.collection` or `collection`).
* **Compression & security**: `Gzip`, `Snappy`, `Lz4`, `Zstd`, TLS/mTLS (TLS 1.2+, strict PEM validation), SCRAM-SHA-256/512, redacted logs, and safe YAML `${ENV_VAR}` expansion.
* **Checkpoint metadata backends**: `couchbase`, `kafka` (compacted topic), `connect` (Java Kafka Connect wire-compatible `connect-offsets`), `file`, or custom (`SetMetadata` / `SetMetadataFunc`).
* **Resilience**: `SinkResponseHandler` (with concurrent `OnBeforeProduce`/`OnAfterProduce` batch hooks + per-item `MarkSkipped()`), built-in dead-letter `RejectionLogSinkResponseHandler`, automatic batch bisection on `MessageSizeTooLarge`, and 15s bounded shutdown drain.
* **Horizontal scaling & observability**: all `go-dcp` membership algorithms plus Prometheus metrics on `/metrics`.

## Benchmarks

**1,000,000** JSON docs (~152 B each, 100% RAM-resident), Couchbase `8.0.4` (`magma`, 128 vBuckets) → Apache Kafka `4.0.2` (KRaft, 6 partitions, `acks=1`, no compression) inside `--cpus=4 --memory=2g` containers on Ryzen 9 7945HX (8 vCPU). Java Connect `4.3.9` (JDK 21) worker startup was pre-warmed; `go-dcp-kafka` was timed from cold start.

| Connector (`streams` / `batch` / `buf` / `conc` / `prio` / `rm`) | Total (`stream`) | Avg / Peak Rate | Avg CPU | Avg / Peak Mem |
|:---|:---:|:---:|:---:|:---:|
| **`go-dcp-kafka` default (`m1` / `2000, 1mb` / `4mb` / `c4` / `high` / `1s`)** | **3.2s** (`2.9s`) | **312.4k / 356.4k /s** | **2.29 cores** | **43.8 / 49.2 MiB** |
| Java Connect `4.3.9` default (`t1` / `2000, 16kb` / `16mb` / `100ms`) | 8.4s (`6.6s`) | 119.0k / 178.1k /s | 3.22 cores | 699.5 / 865.6 MiB |
| **`go-dcp-kafka` 4-stream (`m4` / `2000, 1mb` / `16mb` / `c1` / `high` / `1s`)** | **3.3s** (`3.1s`) | **302.9k / 403.6k /s** | **2.65 cores** | **162.5 / 194.8 MiB** |
| Java Connect `4.3.9` 4-task (`t4` / `2000, 1mb` / `16mb` / `1s`) | 9.0s (`6.3s`) | 111.1k / 241.8k /s | 3.58 cores | 1,070.0 / 1,555.3 MiB |

Default vs. default: **2.6× faster**, **1.4× lower CPU**, **16.0× lower avg memory** (**17.6×** lower peak).

<details>
<summary>Full comparison & priority tuning matrix</summary>

| Connector (`streams` / `batch` / `buf` / `conc` / `prio` / `rm`) | Total (`stream`) | Avg / Peak Rate | Avg CPU | Avg / Peak Mem |
|:---|:---:|:---:|:---:|:---:|
| `go-dcp-kafka` (`m1` / `2000, 1mb` / `16mb` / `c4` / `high` / `100ms`) | 3.2s (`2.9s`) | 312.4k / 360.4k /s | 2.45 cores | 54.3 / 69.6 MiB |
| `go-dcp-kafka` (`m1` / `2000, 1mb` / `16mb` / `c1` / `high` / `100ms`) | 4.2s (`3.9s`) | 238.0k / 285.4k /s | 1.66 cores | 75.8 / 89.9 MiB |
| Java Connect `4.3.9` (`t1` / `2000, 1mb` / `16mb` / `100ms`) | 8.3s (`6.5s`) | 120.5k / 181.0k /s | 3.08 cores | 702.9 / 835.2 MiB |
| `go-dcp-kafka` (`m4` / `2000, 1mb` / `16mb` / `c1` / `high` / `100ms`) | 3.3s (`3.0s`) | 302.8k / 392.8k /s | 2.73 cores | 151.1 / 190.0 MiB |
| Java Connect `4.3.9` (`t4` / `2000, 1mb` / `16mb` / `100ms`) | 8.2s (`6.2s`) | 121.9k / 205.8k /s | 3.76 cores | 1,036.3 / 1,723.9 MiB |
| `go-dcp-kafka` (`m4` / `2000, 1mb` / `16mb` / `c1` / `high` / `off`) | 3.2s (`3.0s`) | 312.2k / 387.2k /s | 2.79 cores | 150.1 / 213.9 MiB |
| Java Connect `4.3.9` (`t4` / `2000, 1mb` / `16mb` / `off`) | 7.3s (`5.6s`) | 137.0k / 270.1k /s | 3.80 cores | 985.1 / 1,683.3 MiB |
| `go-dcp-kafka` (`m1` / `2000, 1mb` / `4mb` / `c1` / `low` / `1s`) | 22.3s (`22.0s`) | 44.8k / 49.8k /s | 1.42 cores | 23.8 / 31.0 MiB |
| `go-dcp-kafka` (`m1` / `2000, 1mb` / `16mb` / `c1` / `medium` / `100ms`) | 6.2s (`5.9s`) | 161.2k / 185.4k /s | 1.76 cores | 32.4 / 37.9 MiB |
| `go-dcp-kafka` (`m1` / `2000, 1mb` / `4mb` / `c1` / `high` / `1s`, `kafka` md) | 4.2s (`4.0s`) | 238.0k / 266.1k /s | 1.73 cores | 37.3 / 42.4 MiB |
| `go-dcp-kafka` (`m1` / `2000, 1mb` / `4mb` / `c1` / `high` / `1s`, `couchbase` md) | 4.3s (`4.0s`) | 232.5k / 268.5k /s | 1.67 cores | 37.1 / 41.9 MiB |
| `go-dcp-kafka` (`m2` / `2000, 1mb` / `16mb` / `c1` / `high` / `100ms`) | 3.2s (`3.0s`) | 312.3k / 496.0k /s | 2.20 cores | 135.3 / 171.0 MiB |
| `go-dcp-kafka` (`m1` / `4000, 4mb` / `16mb` / `c4` / `high` / `1s`) | 3.3s (`3.0s`) | 302.9k / 365.8k /s | 2.27 cores | 82.9 / 110.9 MiB |

Defaulting `dcp.config.priority` to `"high"` avoids Couchbase Server throttling a single `low`-priority DCP stream (`44.8k` → `238.0k /s`), and `concurrentRequest: 4` brings single-instance throughput to `312.4k /s` (**7.0×** over `c1`/`low`). Set `low` or `medium` explicitly to throttle backfill on shared KV nodes.

</details>

## Quick Start

```go
func mapper(event couchbase.Event) []message.KafkaMessage {
	if !event.IsMutated {
		return nil
	}
	return []message.KafkaMessage{{Key: event.Key, Value: event.Value}}
}

func main() {
	c, err := dcpkafka.NewConnectorBuilder("config.yml").SetMapper(mapper).Build() // omit SetMapper to use DefaultMapper
	if err != nil {
		panic(err)
	}
	defer c.Close()
	c.Start()
}
```

Examples: [Struct Config](example/struct-config/main.go) · [Simple File Config](example/simple/main.go) · [Default Mapper](example/default-mapper/main.go) · [Default Completion](example/default-completion/main.go) · [Custom Logger](example/simple-logger/main.go) · [Rejection Log Handler](example/simple-rejection-log-sink-response-handler/main.go) · [Grafana & Prometheus](example/grafana)

**Builder options:** `SetMapper` · `SetBatchMapper` · `SetSinkResponseHandler` · `SetCompletionHandler` · `SetMetadata` / `SetMetadataFunc` · `SetLogger` · `SetMetricCollectors`.

## Configuration

### Parallel batch mapping

```yaml
dcp:
  batch:
    parallel:
      enabled: true
      workers: 0
```

Disabled by default. Zero selects GOMAXPROCS (up to 1024); one keeps sequential mapping.
`SetMapper` callbacks can overlap even for the same key. Use independent, concurrency-safe
mappers and return owned results. The connector passes results to the sink in input order
and retains the existing acknowledgment policy. Mapping buffers one batch of results;
measure CPU and memory before enabling it for lightweight workloads.
`SetBatchMapper` still receives one whole batch. Use `models.MapBatch(batch, 0, fn)` or
`batch.ForEachParallel(0, fn)` there to opt into the configured limit.

See [go-dcp configuration](https://github.com/Trendyol/go-dcp#configuration) for DCP settings. YAML files support `${ENV_VAR}` expansion. `checkpoint.type` defaults to `"auto"` (native `go-dcp` `checkpoint.interval`, default `60s`, plus synchronous saves on rebalance and shutdown); set `checkpoint.type: manual` to commit synchronously after every flushed batch. Unset `dcp.config.priority` defaults to `"high"`.

### Kafka (`kafka.*`)

| Key | Type | Default | Description |
|:---|:---|:---|:---|
| `brokers` | []string | *(required)* | Kafka broker `host:port` list. |
| `collectionTopicMapping` | map[string]string | *(required\*)* | Maps `scope.collection` or `collection` to a topic (\*optional if mapper sets `KafkaMessage.Topic`). |
| `producerBatchSize` | int | `2000` | Max messages per produce batch (`1..1,000,000`). |
| `producerBatchBytes` | int / string | `1mb` | Max estimated RecordBatch v2 size (max `1 GiB`; oversized batches bisect automatically). |
| `producerBatchTickerDuration` | duration | `1s` | Max wait before flushing a partial batch. |
| `concurrentRequest` | int | `4` | Max in-flight produce batches (`1..1024`; `1` = synchronous). |
| `producerMaxAttempts` | int | `math.MaxInt` | Max delivery attempts per produce call. |
| `readTimeout` / `writeTimeout` | duration | `30s` / `30s` | Kafka socket read/write timeouts. |
| `compression` | int8 | `0` | `0`=None, `1`=Gzip, `2`=Snappy, `3`=Lz4, `4`=Zstd. |
| `balancer` | string | `Hash` | `Hash`, `LeastBytes`, `RoundRobin`, `ReferenceHash`, `CRC32Balancer`, `Murmur2Balancer`. |
| `requiredAcks` | int | `1` | `1`=leader (`0`/unset → `1`), `-1`=all ISR. |
| `secureConnection` | bool | `false` | Enable TLS 1.2+ (requires explicit CA unless `tls.skipVerify: true`). |
| `rootCAPath` / `interCAPath` | string | | PEM CA file paths (strict `$VAR`/`${VAR}` expansion & PEM validation). |
| `rootCA` / `interCA` | string | | Inline PEM CA content (redacted in logs). |
| `tls.skipVerify` | bool | `false` | Skip TLS cert verification (requires `secureConnection: true`). |
| `scramUsername` / `scramPassword` | string | | Optional SASL/SCRAM credentials (`scramPassword` redacted). |
| `scramAlgorithm` | string | `SHA512` | `SHA512` or `SHA256`. |
| `metadataTTL` | duration | `60s` | Cached broker metadata TTL. |
| `metadataTopics` | []string | | Restrict cached metadata topics (mapped/rejection/metadata topics auto-included). |
| `clientID` | string | | Kafka client identifier. |
| `allowAutoTopicCreation` | bool | `false` | Skip startup topic check and allow broker auto-creation. |
| `passEventTimeToKafkaTime` | bool | `false` | Forward event timestamp to `kafka.Message.Time`. |
| `rejectionLog.topic` | string | | Dead-letter topic for `NewRejectionLogSinkResponseHandler()`. |
| `rejectionLog.includeValue` | bool | `false` | Include truncated payload in dead-letter records (within 960 KiB envelope). |

### Metadata Backends (`metadata.*`)

`metadata.type` supports `couchbase`, `file`, `kafka` (compacted topic; `config.topic` required, `partition` default `25`, `replicationFactor` default `3`), and `connect` (default `connect-offsets`, compatible with Java `kafka-connect-couchbase` — see [migration guide](docs/migration-from-kafka-connect-couchbase.md)). Set `metadata.readOnly: true` to load without writing.

## Metrics

All `go-dcp` metrics ([reference](https://github.com/Trendyol/go-dcp#exposed-metrics)) and `prometheus.DefaultGatherer` are exposed automatically on `/metrics`. See [example/grafana](example/grafana) for dashboards.

<details>
<summary>Show all 23 connector metrics</summary>

| Metric | Type | Labels | Description |
|:---|:---|:---|:---|
| `cbgo_kafka_connector_latency_ms_current` | Gauge | — | Latest event-to-produce latency (ms). |
| `cbgo_kafka_connector_latency_seconds` | Histogram | — | Event-to-produce latency (s). |
| `cbgo_kafka_connector_batch_produce_latency_ms_current` | Gauge | — | Latest batch produce duration (ms). |
| `cbgo_kafka_connector_batch_produce_duration_seconds` | Histogram | — | Batch produce duration (s). |
| `cbgo_kafka_connector_mapper_duration_seconds` | Histogram | — | Micro-batch mapper duration (s). |
| `cbgo_kafka_connector_batch_size_current` | Gauge | — | Messages in the latest batch produce. |
| `cbgo_kafka_connector_batch_byte_size_current` | Gauge | — | Estimated RecordBatch v2 bytes in latest batch. |
| `cbgo_kafka_connector_batch_in_flight_current` | Gauge | — | In-flight produce requests. |
| `cbgo_kafka_connector_pipeline_pending_acks_current` | Gauge | — | Pending FIFO ack queue depth. |
| `cbgo_kafka_connector_writer_pool_size_current` | Gauge | — | Allocated per-slot `*kafka.Writer` instances. |
| `cbgo_kafka_connector_last_produce_timestamp_seconds` | Gauge | — | Unix timestamp of latest successful produce. |
| `cbgo_kafka_connector_batch_request_total` | Counter | `result` | Completed batch produces (`success`, `error`). |
| `cbgo_kafka_connector_batch_flush_total` | Counter | `reason` | Flushes (`size`, `bytes`, `batch_end`, `ticker`, `shutdown`). |
| `cbgo_kafka_connector_batch_split_total` | Counter | — | Bisection splits after `MessageSizeTooLarge`. |
| `cbgo_kafka_connector_produce_error_total` | Counter | `reason` | Failed produce attempts by error category. |
| `cbgo_kafka_connector_event_skipped_total` | Counter | — | Events discarded by mapper or unknown kind. |
| `cbgo_kafka_connector_message_skipped_total` | Counter | — | Messages skipped by `SinkResponseHandler.OnBeforeProduce`. |
| `cbgo_kafka_connector_pipeline_slot_wait_total` | Counter | — | Pipeline waits for a free flush slot. |
| `cbgo_kafka_connector_pipeline_key_conflict_wait_total` | Counter | — | Pipeline waits on a `(topic, key)` conflict. |
| `cbgo_kafka_connector_rejection_log_total` | Counter | `result` | Dead-letter records (`success`, `error`). |
| `cbgo_kafka_connector_rejection_log_truncated_total` | Counter | — | Dead-letter records truncated to fit budget. |
| `cbgo_kafka_connector_message_total` | Counter | `result`, `topic` | Messages processed (max 1000 topics, `__other__` overflow). |
| `cbgo_kafka_connector_message_bytes_total` | Counter | `result`, `topic` | RecordBatch v2 bytes processed (max 1000 topics). |

</details>

## Development

```bash
make test              # Unit tests with -race
make lint              # golangci-lint v2.15.0 (root + test/integration)
make build-examples    # Build example modules
make compose           # Start Couchbase 8.0.4 + Apache Kafka KRaft
make test-integration  # Live E2E tests with -race
make compose-down      # Stop and remove containers/volumes
```

## Security · Contributing · License

See [SECURITY.md](SECURITY.md) and [CONTRIBUTING.md](CONTRIBUTING.md). Released under the [MIT License](LICENSE).
