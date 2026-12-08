# Go Dcp Kafka

[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Trendyol/go-dcp-kafka/badge)](https://scorecard.dev/viewer/?uri=github.com/Trendyol/go-dcp-kafka) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Trendyol/go-dcp-kafka/badges/coverage.json)](https://github.com/Trendyol/go-dcp-kafka/actions/workflows/build.yml) [![Go Reference](https://pkg.go.dev/badge/github.com/Trendyol/go-dcp-kafka.svg)](https://pkg.go.dev/github.com/Trendyol/go-dcp-kafka) [![Go Report Card](https://goreportcard.com/badge/github.com/Trendyol/go-dcp-kafka)](https://goreportcard.com/report/github.com/Trendyol/go-dcp-kafka)

Go implementation of the [Kafka Connect Couchbase](https://github.com/couchbase/kafka-connect-couchbase) source connector, powered by [go-dcp](https://github.com/Trendyol/go-dcp).

**Go Dcp Kafka** streams documents from Couchbase Database Change Protocol (DCP) via `go-dcp`'s typed micro-batched `BatchConsumer` pipeline and publishes Kafka events in near real-time with at-least-once delivery guarantees.

See the [Java Kafka Connect migration guide](docs/migration-from-kafka-connect-couchbase.md) when migrating from the official Java `kafka-connect-couchbase` connector without a full refeed.

## Features

* **Less resource usage** and **higher throughput** (see [Benchmarks](#benchmarks)).
* **At-least-once delivery** with manual checkpoints (`checkpoint.type: manual`) acknowledged strictly after Kafka produce succeeds (or is finalized by a `SinkResponseHandler`).
* **Per-event `Mapper` and batch-level `SetBatchMapper`** for batched enrichment/lookups on `go-dcp` micro-batches.
* **Custom Kafka key, headers, topic override, and event timestamp forwarding** (`passEventTimeToKafkaTime`).
* **Fan-out**: emit multiple Kafka messages for a single DCP event, with automatic size and byte-limit chunking (`producerBatchSize`, `producerBatchBytes`).
* **Concurrent produce pipelining by default** (`concurrentRequest: 4`) preserving strict per-`(topic, key)` ordering and FIFO offset acknowledgments (set `1` for synchronous sequential flushes).
* **Decoupled periodic checkpoint commits** (`batchCommitTickerDuration`, flushed synchronously during rebalance and graceful shutdown).
* **Bounded graceful shutdown** on `SIGTERM`/`SIGINT`/`SIGABRT` (drains in-flight produce calls up to 15s even when `producerMaxAttempts` is `math.MaxInt`).
* **Handles mutations, deletions (including body bytes when present), expirations, and multi-scope collections** (`scope.collection` or `collection` keys in `collectionTopicMapping`).
* **Kafka compression** support (`None`, `Gzip`, `Snappy`, `Lz4`, `Zstd`).
* **TLS / mTLS & SCRAM-SHA-512 / SCRAM-SHA-256** authentication with strict PEM CA validation and redacted credential logging.
* **Safe YAML `${ENV_VAR}` expansion** applied to parsed YAML AST scalar nodes (prevents YAML injection from special characters in secrets).
* **Checkpoint metadata backends**: `couchbase`, `kafka` (compacted topic), `connect` (Kafka Connect `connect-offsets`), `file`, or custom external metadata via `SetMetadata` / `SetMetadataFunc`.
* **Scale up and down** via `go-dcp` membership algorithms (`couchbase`, `kubernetesHa`, `kubernetesStatefulSet`, `static`).
* **Rich Prometheus observability**: latency gauges & histograms, batch size/byte/in-flight gauges, batch request and per-topic message counters, custom collectors via `SetMetricCollectors`, plus automatic `prometheus.DefaultGatherer` exposure on `/metrics` (from `go-dcp v1.4.3`).

## Benchmarks

Re-evaluated in a single session with **1,000,000** JSON documents (~152 B each, `336.1 MiB` RAM / `85.2 MiB` disk in Couchbase, 100% RAM-resident in a `1536 MiB` bucket with `0` replicas) streaming from **Couchbase Server `8.0.4`** (default `magma` storage engine, `128` vBuckets) to single-node **Apache Kafka `4.0.2`** (KRaft, `1 GiB` heap, fresh `6`-partition topic per run, `acks=1`, `compression=none`) over an isolated Docker bridge network on an AMD Ryzen 9 7945HX host (8 vCPU).

Each run ran sequentially inside a strictly capped container (`--cpus=4 --memory=2g --memory-swap=2g`), measured via cgroup v2 (`cpu.stat` and working-set memory `memory.current - inactive_file`) and Kafka partition high-watermarks sampled every `100ms` (with peak rates computed over `1s` windows). Multi-instance `go-dcp-kafka` runs (`m2` / `m4`, `static` membership) ran all processes inside the **same** `--cpus=4 --memory=2g` container for an apples-to-apples resource budget against Java Kafka Connect's `tasks.max=4`.

Official Java **`kafka-connect-couchbase` `4.3.9`** (`dcp-client` `0.58.0`) ran on `apache/kafka:4.0.2` (OpenJDK `21.0.10` LTS, `-Xms512m -Xmx1536m`, `offset.flush.interval.ms=5000`, `RawJsonSourceHandler`, `StringConverter` / `ByteArrayConverter`). Java Connect worker JVM startup and plugin scanning were **pre-warmed and excluded** from Java's timer; `go-dcp-kafka` was timed from cold container start (first offset in `0.2–0.3s` vs. `1.7–2.7s` task start for Java after worker boot). Matched Java runs set `producer.override.enable.idempotence=false` because Kafka `4.0` enables idempotence by default (which requires `acks=all`).

### Primary Comparison (`go-dcp-kafka` vs. Java `kafka-connect-couchbase` `4.3.9`)

| Connector & Configuration (`streams` / `batch` / `buf` / `conc` / `prio` / rollback mitigation) | Total Time (`stream`) | Avg / Peak Rate | Avg CPU Usage | Avg / Peak Memory |
|:---|:---:|:---:|:---:|:---:|
| **`go-dcp-kafka` default (`m1` / `2000, 1mb` / `4mb` / `c4` / `high` / `rm=1s`)** | **3.2s** (`2.9s`) | **312.4k / 356.4k /s** | **2.29 cores** | **43.8 / 49.2 MiB** |
| Java Connect `4.3.9` default (`t1` / `2000, 16kb` / `16mb` / `rm=100ms`) | 8.4s (`6.6s`) | 119.0k / 178.1k /s | 3.22 cores | 699.5 / 865.6 MiB |
| **`go-dcp-kafka` matched 1-stream (`m1` / `2000, 1mb` / `16mb` / `c4` / `high` / `rm=100ms`)** | **3.2s** (`2.9s`) | **312.4k / 360.4k /s** | **2.45 cores** | **54.3 / 69.6 MiB** |
| **`go-dcp-kafka` matched 1-stream sync (`m1` / `2000, 1mb` / `16mb` / `c1` / `high` / `rm=100ms`)** | **4.2s** (`3.9s`) | **238.0k / 285.4k /s** | **1.66 cores** | **75.8 / 89.9 MiB** |
| Java Connect `4.3.9` matched 1-task (`t1` / `2000, 1mb` / `16mb` / `rm=100ms`) | 8.3s (`6.5s`) | 120.5k / 181.0k /s | 3.08 cores | 702.9 / 835.2 MiB |
| **`go-dcp-kafka` matched 4-stream (`m4` / `2000, 1mb` / `16mb` / `c1` / `high` / `rm=100ms`)** | **3.3s** (`3.0s`) | **302.8k / 392.8k /s** | **2.73 cores** | **151.1 / 190.0 MiB** |
| Java Connect `4.3.9` matched 4-task (`t4` / `2000, 1mb` / `16mb` / `rm=100ms`) | 8.2s (`6.2s`) | 121.9k / 205.8k /s | 3.76 cores | 1,036.3 / 1,723.9 MiB |
| **`go-dcp-kafka` matched 4-stream (`m4` / `2000, 1mb` / `16mb` / `c1` / `high` / `rm=1s`)** | **3.3s** (`3.1s`) | **302.9k / 403.6k /s** | **2.65 cores** | **162.5 / 194.8 MiB** |
| Java Connect `4.3.9` matched 4-task (`t4` / `2000, 1mb` / `16mb` / `rm=1s`) | 9.0s (`6.3s`) | 111.1k / 241.8k /s | 3.58 cores | 1,070.0 / 1,555.3 MiB |
| **`go-dcp-kafka` matched 4-stream (`m4` / `2000, 1mb` / `16mb` / `c1` / `high` / `rm=off`)** | **3.2s** (`3.0s`) | **312.2k / 387.2k /s** | **2.79 cores** | **150.1 / 213.9 MiB** |
| Java Connect `4.3.9` matched 4-task (`t4` / `2000, 1mb` / `16mb` / `rm=off`) | 7.3s (`5.6s`) | 137.0k / 270.1k /s | 3.80 cores | 985.1 / 1,683.3 MiB |

### `go-dcp-kafka` Tuning & Priority Breakdown

| Configuration (`streams` / `batch` / `buf` / `conc` / `prio` / metadata) | Total Time (`stream`) | Avg / Peak Rate | Avg CPU Usage | Avg / Peak Memory |
|:---|:---:|:---:|:---:|:---:|
| `m1` / `2000, 1mb` / `4mb` / `c1` / `low` / `rm=1s` (`kafka` md) | 22.3s (`22.0s`) | 44.8k / 49.8k /s | 1.42 cores | 23.8 / 31.0 MiB |
| `m1` / `2000, 1mb` / `16mb` / `c1` / `medium` / `rm=100ms` (`kafka` md) | 6.2s (`5.9s`) | 161.2k / 185.4k /s | 1.76 cores | 32.4 / 37.9 MiB |
| `m1` / `2000, 1mb` / `4mb` / `c1` / `high` / `rm=1s` (`kafka` md) | 4.2s (`4.0s`) | 238.0k / 266.1k /s | 1.73 cores | 37.3 / 42.4 MiB |
| `m1` / `2000, 1mb` / `4mb` / `c1` / `high` / `rm=1s` (`couchbase` md) | 4.3s (`4.0s`) | 232.5k / 268.5k /s | 1.67 cores | 37.1 / 41.9 MiB |
| **`m1` / `2000, 1mb` / `4mb` / `c4` / `high` / `rm=1s` (`kafka` md — default)** | **3.2s** (`2.9s`) | **312.4k / 356.4k /s** | **2.29 cores** | **43.8 / 49.2 MiB** |
| `m1` / `4000, 4mb` / `16mb` / `c4` / `high` / `rm=1s` (`kafka` md) | 3.3s (`3.0s`) | 302.9k / 365.8k /s | 2.27 cores | 82.9 / 110.9 MiB |
| `m2` / `2000, 1mb` / `16mb` / `c1` / `high` / `rm=100ms` (`kafka` md) | 3.2s (`3.0s`) | 312.3k / 496.0k /s | 2.20 cores | 135.3 / 171.0 MiB |
| `m4` / `2000, 1mb` / `16mb` / `c1` / `low` / `rm=100ms` (`kafka` md) | 7.3s (`7.0s`) | 137.0k / 152.6k /s | 2.88 cores | 117.1 / 146.6 MiB |

> **Why `dcp.config.priority` defaults to `"high"` and `kafka.concurrentRequest` defaults to `4`:**
> `go-dcp` leaves an unset `dcp.config.priority` at `"low"` (`set_priority=low`), which caused Couchbase Server `8.0.4` (`magma`) to throttle a single DCP stream to `44.8k docs/s` (`22.3s`), whereas Java `dcp-client` `0.58.0` never sends `set_priority=low` and streams unthrottled. Defaulting `dcp.config.priority` to `"high"` (matching Java Connect) plus `kafka.concurrentRequest` to `4` (matching `go-dcp-elasticsearch`) cuts single-instance time from `22.3s` to **`3.2s`** (**7.0× faster**) while keeping `dcp.bufferSize` at a lean `4mb` (`43.8 MiB` avg / `49.2 MiB` peak). On `16mb` buffers, `c4` also drains `gocbcore`'s internal DCP queue fast enough to cut memory by **28%** vs. `c1` (`54.3` vs. `75.8 MiB`). Set `dcp.config.priority: low` or `medium` explicitly if you want to throttle initial backfill on shared KV nodes.

Key takeaways vs. official Java `kafka-connect-couchbase` `4.3.9` (OpenJDK `21`):

* **Default vs. default:** **2.6× faster** end-to-end (`3.2s` vs. `8.4s`; **2.3× faster** steady stream `2.9s` vs. `6.6s`), **2.0× higher peak rate** (`356.4k` vs. `178.1k /s`), **1.4× lower CPU** (`2.29` vs. `3.22` cores), **16.0× lower average memory** (`43.8` vs. `699.5 MiB`), and **17.6× lower peak memory** (`49.2` vs. `865.6 MiB`).
* **Single `go-dcp-kafka` default vs. Java 4-task (`rm=1s`):** **2.8× faster** (`3.2s` vs. `9.0s`), **1.6× lower CPU** (`2.29` vs. `3.58` cores), **24.4× lower average memory** (`43.8` vs. `1,070.0 MiB`), and **31.6× lower peak memory** (`49.2` vs. `1,555.3 MiB`).
* **Matched 1-stream (`rm=100ms`, `16mb` buffer):** **2.6× faster** with `c4` (`3.2s` vs. `8.3s`, **1.3× lower CPU**, **12.9× lower avg memory**) and **2.0× faster** with `c1` (`4.2s` vs. `8.3s`, **1.9× lower CPU**, **9.3× lower avg memory**).
* **Matched 4-stream horizontal scale (`m4` vs. `t4`):** **2.5× faster** at `rm=100ms` (`3.3s` vs. `8.2s`, **6.9× lower avg / 9.1× lower peak memory**), **2.7× faster** at `rm=1s` (`3.3s` vs. `9.0s`), and **2.3× faster** at `rm=off` (`3.2s` vs. `7.3s`). Even 4 instances at `priority: low` finish faster (`7.3s` vs. `8.2s`) with **8.9× lower average memory** (`117.1` vs. `1,036.3 MiB`), while `m2` at `high` already saturates the single-node cluster at **`496.0k /s` peak**.
* **Checkpoint backend & rollback mitigation:** Compacted `kafka` metadata and `couchbase` metadata perform nearly identically (`4.2s`, `37.3 MiB` vs. `4.3s`, `37.1 MiB`), and `go-dcp-kafka` throughput is unaffected across `rm=100ms`, `rm=1s`, and `rm=off` (`4.2s` on `m1`/`c1`, `3.2–3.3s` on `m4`).

## Example

See [Struct Config](example/struct-config/main.go), [Simple File Config](example/simple/main.go), [Default Mapper](example/default-mapper/main.go), [Default Completion](example/default-completion/main.go), [Custom Logger](example/simple-logger/main.go), [Rejection Log Handler](example/simple-rejection-log-sink-response-handler/main.go), and [Grafana & Prometheus](example/grafana).

```go
func mapper(event couchbase.Event) []message.KafkaMessage {
	// return nil if you wish to discard the event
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

func main() {
	c, err := dcpkafka.NewConnectorBuilder(&config.Connector{
		Dcp: dcpConfig.Dcp{
			Hosts:      []string{"localhost:8091"},
			Username:   "user",
			Password:   "password",
			BucketName: "dcp-test",
			Dcp: dcpConfig.ExternalDcp{
				Group: dcpConfig.DCPGroup{
					Name: "groupName",
					Membership: dcpConfig.DCPGroupMembership{
						RebalanceDelay: 3 * time.Second,
					},
				},
			},
			Metadata: dcpConfig.Metadata{
				Config: map[string]string{
					"bucket":     "checkpoint-bucket-name",
					"scope":      "_default",
					"collection": "_default",
				},
				Type: "couchbase",
			},
			Debug: true,
		},
		Kafka: config.Kafka{
			CollectionTopicMapping: map[string]string{"_default": "topic"},
			Brokers:                []string{"localhost:9092"},
		},
	}).SetMapper(mapper).Build()
	if err != nil {
		panic(err)
	}

	defer c.Close()
	c.Start()
}
```

### Builder Options

* `SetMapper(Mapper)`: maps each `couchbase.Event` to zero or more `message.KafkaMessage` values (default: `DefaultMapper`).
* `SetBatchMapper(BatchMapper)`: maps an entire owned `*models.Batch` micro-batch at once; overrides `SetMapper`.
* `SetSinkResponseHandler(kafka.SinkResponseHandler)`: receives `OnInit`, `OnSuccess`, and `OnError` callbacks (see `kafka.NewRejectionLogSinkResponseHandler()`).
* `SetCompletionHandler(func([]sKafka.Message, error))`: attaches a `segmentio/kafka-go` `Writer.Completion` callback (see `producer.DefaultCompletion`).
* `SetMetadata(metadata.Metadata)` / `SetMetadataFunc(func(dcpCouchbase.Client) metadata.Metadata)`: injects a custom checkpoint metadata store.
* `SetLogger(*slog.Logger)`: passes a custom `*slog.Logger` to `dcp.NewBatchDcpWithLogger` during `Build()` without mutating the global logger prematurely.
* `SetMetricCollectors(...prometheus.Collector)`: registers additional Prometheus collectors on the connector's `/metrics` endpoint.

## Configuration

### DCP Configuration

See [go-dcp configuration](https://github.com/Trendyol/go-dcp#configuration).

> **Note:** `checkpoint.type` is enforced to `"manual"` before initializing `go-dcp` so checkpoints only advance after Kafka acknowledges writes. Passing `checkpoint.type: auto` logs a warning and overrides it; any other non-empty value returns a validation error. When `dcp.config.priority` is unset, `go-dcp-kafka` defaults it to `"high"` (matching official Java `kafka-connect-couchbase`'s unthrottled DCP stream priority); set `"medium"` or `"low"` explicitly to throttle backfill on shared Couchbase KV clusters. `go-dcp`'s lean `dcp.bufferSize` (`4mb`) and `dcp.connectionBufferSize` (`1mb`) defaults are preserved.

### Kafka Specific Configuration

| Variable                            | Type              | Required | Default     | Description |
|-------------------------------------|-------------------|----------|-------------|-------------|
| `kafka.collectionTopicMapping`      | map[string]string | no*      |             | Maps Couchbase `scope.collection` (checked first) or `collection` to a Kafka topic. **If `KafkaMessage.Topic` is set by the mapper, it overrides this mapping.** (*Required unless the mapper sets `Topic` on every emitted message.) |
| `kafka.brokers`                     | []string          | yes      |             | Kafka broker `host:port` addresses. |
| `kafka.producerBatchSize`           | int               | no       | `2000`      | Maximum message count per produce batch (`1..1,000,000`). |
| `kafka.producerBatchBytes`          | int or string     | no       | `1mb`       | Maximum estimated RecordBatch v2 wire size in bytes, including the 61-byte batch header and varint record/header overhead (supports human units like `1mb`, max `1 GiB`). Batches flush before overflowing; a single message larger than this limit is emitted alone, and multi-message batches rejected by the broker with `MessageSizeTooLarge` are automatically bisected and retried in order. |
| `kafka.producerBatchTickerDuration` | time.Duration     | no       | `1s`        | Maximum time a partial DCP micro-batch waits before flushing to Kafka. |
| `kafka.batchCommitTickerDuration`   | *time.Duration    | no       | `5s`        | Interval for decoupled manual checkpoint commits. Set to `0s` to commit synchronously after every batch flush. Rebalances and shutdown always drain and commit synchronously. |
| `kafka.concurrentRequest`           | int               | no       | `4`         | Maximum concurrent in-flight Kafka `WriteMessages` batches (`1..1024`). Values `> 1` enable pipelining with strict per-`(topic, key)` ordering and FIFO offset acknowledgment. Set `1` for strictly synchronous sequential flushes. |
| `kafka.producerMaxAttempts`         | int               | no       | `math.MaxInt` | Maximum delivery attempts per produce call (`segmentio/kafka-go`). |
| `kafka.readTimeout`                 | time.Duration     | no       | `30s`       | Timeout for Kafka read operations. Admin RPCs (`Metadata`, `ListOffsets`, `DescribeConfigs`, `CreateTopics`) use `max(readTimeout, writeTimeout)`. |
| `kafka.writeTimeout`                | time.Duration     | no       | `30s`       | Timeout for Kafka write operations. |
| `kafka.compression`                 | int8              | no       | `0`         | Compression codec: `0`=None, `1`=Gzip, `2`=Snappy, `3`=Lz4, `4`=Zstd. |
| `kafka.balancer`                    | string            | no       | `Hash`      | Partition balancer: `Hash`, `LeastBytes`, `RoundRobin`, `ReferenceHash`, `CRC32Balancer`, `Murmur2Balancer`. |
| `kafka.requiredAcks`                | int               | no       | `1`         | Broker ack requirement: `1`=leader (`0`/unset defaults to `1`), `-1`=all ISR. |
| `kafka.secureConnection`            | bool              | no       | `false`     | Enable TLS (minimum TLS 1.2) and optional SASL/SCRAM authentication. Requires an explicit CA (`rootCA`/`rootCAPath`/`interCA`/`interCAPath`) unless `tls.skipVerify: true` (OS system root CAs are not loaded). |
| `kafka.rootCAPath`                  | string            | no       |             | Path to root CA PEM file (supports strict `$VAR`/`${VAR}` expansion — errors on unset variables — and strict PEM validation; requires `secureConnection: true`). |
| `kafka.interCAPath`                 | string            | no       |             | Path to intermediate CA PEM file (supports strict `$VAR`/`${VAR}` expansion — errors on unset variables — and strict PEM validation). |
| `kafka.rootCA`                      | string            | no       |             | Inline root CA PEM content (redacted in logs/JSON). |
| `kafka.interCA`                     | string            | no       |             | Inline intermediate CA PEM content (redacted in logs/JSON). |
| `kafka.scramUsername`               | string            | no       |             | SCRAM username (omit both username and password for TLS-only / mTLS). |
| `kafka.scramPassword`               | string            | no       |             | SCRAM password (redacted in logs/JSON). |
| `kafka.scramAlgorithm`              | string            | no       | `SHA512`    | SCRAM hash algorithm: `SHA512` (`SHA-512`) or `SHA256` (`SHA-256`). |
| `kafka.tls.skipVerify`              | bool              | no       | `false`     | Disable TLS server certificate verification (logs warning; requires `secureConnection: true`). mTLS `Cert`/`Key` byte slices may also be set in Go via `config.TLS`. |
| `kafka.metadataTTL`                 | time.Duration     | no       | `60s`       | TTL for broker metadata cached by `segmentio/kafka-go`. |
| `kafka.metadataTopics`              | []string          | no       |             | Restrict cached metadata to the listed topics to reduce memory on large clusters. When set, mapped `collectionTopicMapping` targets, `rejectionLog.topic`, and the configured `kafka`/`connect` metadata topic are automatically merged in. |
| `kafka.clientID`                    | string            | no       |             | Client identifier sent to Kafka brokers. |
| `kafka.allowAutoTopicCreation`      | bool              | no       | `false`     | Skip startup topic existence check and allow broker auto topic creation. |
| `kafka.passEventTimeToKafkaTime`    | bool              | no       | `false`     | Populate `kafka.Message.Time` from `KafkaMessage.EventTime` (if set) or the Couchbase DCP event time. |
| `kafka.rejectionLog.topic`          | string            | no       |             | Dead-letter topic used by `kafka.NewRejectionLogSinkResponseHandler()`. |
| `kafka.rejectionLog.includeValue`   | bool              | no       | `false`     | Include message value (UTF-8-safe truncated to 512 KiB, with a 900 KiB JSON ceiling and 960 KiB total RecordBatch v2 envelope budget covering key, headers, error, and value below Kafka's 1,048,588-byte default `message.max.bytes`). Errors are sanitized for embedded URL credentials and truncated to 64 KiB. |

### Kafka & Connect Metadata Configuration

| Variable            | Type              | Description |
|---------------------|-------------------|-------------|
| `metadata.type`     | string            | Metadata backend: `kafka`, `connect`, `file`, or `couchbase`. |
| `metadata.readOnly` | bool              | Read-only mode (loads checkpoints without writing updates). |
| `metadata.config`   | map[string]string | For `kafka`: `topic` (required), `partition` (default `25`), `replicationFactor` (default `3`; `min.insync.replicas` automatically clamps to `min(2, replicationFactor)`). Checks whether the topic already exists and is compacted before creating (skipping creation when `metadata.readOnly: true`). For `connect`: optional `topic` (default `connect-offsets`; verified compacted at startup, wire-compatible with Java `kafka-connect-couchbase` — see [migration guide](docs/migration-from-kafka-connect-couchbase.md)). `kafka` isolates checkpoints by `groupName` only (use distinct `groupName` values across buckets sharing one topic), whereas `connect` isolates by `(groupName, bucketName)`. Both backends pin deterministic key-affine balancers (`Hash` for `kafka`, `Murmur2Balancer` for `connect`), require `acks=all`, forbid auto topic creation, and support `SupportsDirtyOnlySave`, context timeouts, and tombstone `Clear`. |

## Exposed Metrics

| Metric Name                                             | Type      | Labels            | Description |
|---------------------------------------------------------|-----------|-------------------|-------------|
| `cbgo_kafka_connector_latency_ms_current`               | Gauge     | —                 | Latest end-to-end latency from Couchbase event time to Kafka produce completion (ms). |
| `cbgo_kafka_connector_latency_seconds`                  | Histogram | —                 | Histogram of end-to-end latency from Couchbase event time to Kafka produce completion (s). |
| `cbgo_kafka_connector_batch_produce_latency_ms_current` | Gauge     | —                 | Duration of the latest Kafka batch produce request (ms). |
| `cbgo_kafka_connector_batch_produce_duration_seconds`   | Histogram | —                 | Histogram of Kafka batch produce request duration (s). |
| `cbgo_kafka_connector_mapper_duration_seconds`          | Histogram | —                 | Histogram of time spent mapping DCP micro-batches into Kafka messages (s). |
| `cbgo_kafka_connector_checkpoint_commit_duration_seconds` | Histogram | —               | Histogram of manual DCP checkpoint commit duration (s). |
| `cbgo_kafka_connector_batch_size_current`               | Gauge     | —                 | Number of messages sent in the latest Kafka batch produce request. |
| `cbgo_kafka_connector_batch_byte_size_current`          | Gauge     | —                 | Estimated RecordBatch v2 size in bytes sent in the latest Kafka batch produce request. |
| `cbgo_kafka_connector_batch_in_flight_current`          | Gauge     | —                 | Current number of Kafka batch produce requests in flight. |
| `cbgo_kafka_connector_pipeline_pending_acks_current`    | Gauge     | —                 | Current FIFO offset acknowledgment queue depth in the concurrent produce pipeline. |
| `cbgo_kafka_connector_writer_pool_size_current`         | Gauge     | —                 | Current number of lazily allocated `*kafka.Writer` instances in the exclusive per-slot pool. |
| `cbgo_kafka_connector_last_produce_timestamp_seconds`   | Gauge     | —                 | Unix timestamp (seconds) of the latest successful Kafka batch produce (`0` before first success). |
| `cbgo_kafka_connector_batch_request_total`              | Counter   | `result`          | Total Kafka batch produce requests completed (`success`, `error`). |
| `cbgo_kafka_connector_batch_flush_total`                | Counter   | `reason`          | Total Kafka batches flushed by trigger reason (`size`, `bytes`, `batch_end`, `ticker`, `shutdown`). |
| `cbgo_kafka_connector_batch_split_total`                | Counter   | —                 | Total bisection splits triggered after broker `MessageSizeTooLarge` responses. |
| `cbgo_kafka_connector_produce_error_total`              | Counter   | `reason`          | Total failed produce attempts by classified reason (`message_too_large`, `timeout`, `authorization`, `leader_not_available`, `canceled`, `other`). |
| `cbgo_kafka_connector_dcp_event_total`                  | Counter   | `kind`            | Total DCP events received by kind (`mutation`, `deletion`, `expiration`). |
| `cbgo_kafka_connector_event_skipped_total`              | Counter   | —                 | Total DCP events discarded by the mapper or with an unknown event kind. |
| `cbgo_kafka_connector_pipeline_slot_wait_total`         | Counter   | —                 | Total times the concurrent pipeline waited for a free in-flight produce slot. |
| `cbgo_kafka_connector_pipeline_key_conflict_wait_total` | Counter   | —                 | Total times the concurrent pipeline waited on an in-flight `(topic, key)` ordering conflict. |
| `cbgo_kafka_connector_checkpoint_commit_total`          | Counter   | —                 | Total non-idle manual DCP checkpoint commits executed. |
| `cbgo_kafka_connector_rejection_log_total`              | Counter   | `result`          | Total dead-letter records handled by `RejectionLogSinkResponseHandler` (`success`, `error`). |
| `cbgo_kafka_connector_rejection_log_truncated_total`    | Counter   | —                 | Total dead-letter records whose payload, key, error, or headers were truncated to fit within the broker size budget. |
| `cbgo_kafka_connector_message_total`                    | Counter   | `result`, `topic` | Total Kafka messages processed (`success`, `error`, capped at 1000 unique topics with `__other__` overflow). |
| `cbgo_kafka_connector_message_bytes_total`              | Counter   | `result`, `topic` | Total estimated RecordBatch v2 record bytes processed (`success`, `error`, capped at 1000 unique topics with `__other__` overflow). |

All DCP metrics documented in [go-dcp](https://github.com/Trendyol/go-dcp#exposed-metrics) (as well as `prometheus.DefaultGatherer` metrics in `go-dcp v1.4.3`) are exposed automatically on `/metrics`.

## Development

```bash
make test              # Run unit tests with -race
make coverage          # Run unit tests with atomic coverage report
make lint              # Run golangci-lint v2.15.0 on root and test/integration
make fmt               # Format code with gofumpt and goimports
make build-examples    # Compile all example modules
make compose           # Start local Couchbase 8.0.4 + Apache Kafka KRaft stack
make test-integration  # Run end-to-end integration tests with -race
make compose-down      # Tear down local containers and volumes
```

## Breaking Changes

| Date taking effect | Date announced    | Change                          | How to check    |
|--------------------|-------------------|---------------------------------|-----------------|
| November 11, 2023  | November 11, 2023 | Creating connector via builder  | Compile project |

## Security

Please see [SECURITY.md](SECURITY.md) for supported versions and responsible vulnerability reporting.

## Grafana Metric Dashboard

See [Grafana & Prometheus Example](example/grafana).

## Contributing

Go Dcp Kafka is always open for direct contributions. Please check our [Contribution Guideline](./CONTRIBUTING.md).

## License

Released under the [MIT License](LICENSE).
