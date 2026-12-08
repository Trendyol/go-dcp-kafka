# Migrating from Java Kafka Connect Couchbase

This guide walks through migrating from the official Java **[Kafka Connect Couchbase](https://github.com/couchbase/kafka-connect-couchbase) source connector (`4.x`)** to **`go-dcp-kafka`** (backed by [`go-dcp`](https://github.com/Trendyol/go-dcp) `v1.4.3`, Go `1.26`).

Unlike migrations that require a full backfill, `go-dcp-kafka`'s `metadata.type: connect` backend is **wire-compatible with Kafka Connect's `connect-offsets` topic** (verified end-to-end against `kafka-connect-couchbase` `4.3.9` in [connect_migration_test.go](../test/integration/connect_migration_test.go)), allowing you to stop the Java connector and resume streaming from its exact per-vBucket DCP checkpoints without refeeding.

## 1. Key Architectural Differences

| Aspect | Java `kafka-connect-couchbase` (`4.3.x`) | `go-dcp-kafka` |
|---|---|---|
| **Distribution** | Kafka Connect plugin JAR running inside a JVM Connect worker cluster (REST API) | Go library compiled into your own single static binary (YAML file or Go `config.Connector` struct) |
| **Config format** | Kafka Connect JSON / `.properties` + worker `connect-distributed.properties` | YAML (`config.yml` with safe AST-level `${ENV_VAR}` expansion) or Go structs |
| **Document mapping & filtering** | `SourceHandler`, `Filter`, `Converter`, and Kafka Connect SMTs | Native Go `Mapper` (`SetMapper`) or micro-batch `BatchMapper` (`SetBatchMapper`) |
| **Default delete handling** | `RawJsonSourceHandler` emits `null`-value tombstones on deletions/expirations | `DefaultMapper` **skips deletions and expirations** — register a custom `Mapper` to emit tombstones (see [Section 3](#3-migrating-source-handlers-filters--smts)) |
| **Default data-topic partitioner** | Kafka Java producer `DefaultPartitioner` (**Murmur2**) | `Hash` (FNV-1a) — set `kafka.balancer: Murmur2Balancer` to preserve exact key-to-partition placement |
| **Batching & oversized batches** | `couchbase.batch.size.max = 2000`, producer `batch.size = 16384` (16 KiB) | `producerBatchSize: 2000`, `producerBatchBytes: 1mb` (exact RecordBatch v2 sizing with automatic bisection on broker `MessageSizeTooLarge`) |
| **Concurrent produce** | Async Kafka producer buffer (`max.in.flight.requests.per.connection`) | `concurrentRequest: 4` (exclusive per-slot `*kafka.Writer` pool with strict per-`(topic, key)` ordering and FIFO offset acknowledgment) |
| **Rollback mitigation** | `couchbase.persistence.polling.interval = 100ms` | `rollbackMitigation.interval: 1s` (`disabled: false`) |
| **Checkpoint persistence** | Compacted `offset.storage.topic` (`connect-offsets`) | `connect` (**wire-compatible with `connect-offsets`** — see [Section 5](#5-checkpoint--cutover-strategies)), `kafka` (compacted topic), `couchbase`, `file`, or custom `SetMetadata` |
| **Dead-letter / rejection log** | Kafka Connect worker DLQ (`errors.deadletterqueue.topic.name`) | Opt-in via `SetSinkResponseHandler(kafka.NewRejectionLogSinkResponseHandler())` + `kafka.rejectionLog` config (dedicated `BatchSize=1` writer, 960 KiB RecordBatch v2 ceiling) |
| **Kafka compatibility** | Apache Kafka 2.x–4.x (via Kafka Connect framework) | Apache Kafka **3.9.x–4.0.x** (tested via `segmentio/kafka-go` in CI) |
| **Resource profile** | Higher JVM heap & CPU footprint (`699.5 MiB` avg / `865.6 MiB` peak in 1M-doc [benchmarks](../README.md#benchmarks)) | Low native footprint (`43.8 MiB` avg / `49.2 MiB` peak, **2.6× faster** default-vs-default in [benchmarks](../README.md#benchmarks)) |

## 2. Configuration Mapping (Kafka Connect → YAML)

### Connector Identity & Scaling

| Java Connect Property | `go-dcp-kafka` YAML | Notes |
|---|---|---|
| `name` (connector name) | `dcp.group.name` | **Must match the exact Java connector `name`** when migrating in place with `metadata.type: connect`. Use a **new** name when running a parallel shadow deployment. |
| `tasks.max` | Horizontal replicas + `dcp.group.membership.type` | Kafka Connect runs tasks inside worker JVMs; `go-dcp-kafka` splits vBuckets across replicas using `couchbase` *(default)*, `kubernetesStatefulSet`, `kubernetesHa`, or `static` (`memberNumber` / `totalMembers`, 1-based). |
| Worker `rebalance.delay` | `dcp.group.membership.rebalanceDelay` | Delay before rebalancing vBuckets on member join/leave. |

### Couchbase & DCP

| Java Connect Property | `go-dcp-kafka` YAML | Notes |
|---|---|---|
| `couchbase.seed.nodes` | `hosts: ['cb1:8091', 'cb2:8091']` | Standard Couchbase seed hosts (`host:port`). |
| `couchbase.bucket` | `bucketName` | **Must match the exact Java `couchbase.bucket`** when reusing `connect-offsets` checkpoints. |
| `couchbase.username` / `couchbase.password` | `username` / `password: ${CB_PASSWORD}` | Inline `${ENV_VAR}` placeholders expand safely on parsed YAML scalar nodes when loading from a file path. |
| `couchbase.enable.tls` / `couchbase.trust.store.path` | `secureConnection: true` / `rootCAPath` | Convert Java JKS/PKCS12 truststores to PEM format. |
| `couchbase.scope` / `couchbase.collections` | `scopeName` / `collectionNames` (or multi-scope `scopes:`) | `go-dcp v1.4.3` supports multiple scopes via `scopes: [{name, collections}]`. |
| `couchbase.stream.from = BEGINNING` / `SAVED_OFFSET_OR_BEGINNING` | `checkpoint.autoReset: earliest` *(default)* | Also supports `latest`, `timestamp` (with `checkpoint.startTime`), and `offsets` (with `checkpoint.initialOffsets`). |
| `couchbase.stream.from = NOW` / `SAVED_OFFSET_OR_NOW` | `checkpoint.autoReset: latest` | Starts from current high seqNos when no saved checkpoint exists. |
| `couchbase.compression = ENABLED` | `dcp.config.disableCompression: false` *(default)* | Inverted boolean name (`DISABLED` → `true`). |
| `couchbase.flow.control.buffer = 16m` | `dcp.bufferSize: 4mb` *(default)* | `go-dcp` also exposes `dcp.connectionBufferSize` (`1mb` default) and opt-in `dcp.prefetch.enabled` (`false` default). |
| `couchbase.persistence.polling.interval = 100ms` | `rollbackMitigation.interval: 1s` *(default)* | Set `rollbackMitigation.interval: 100ms` for identical polling cadence, or `rollbackMitigation.disabled: true` (equivalent to Java `'0'`). |
| `couchbase.no.value = true` | `dcp.config.noValue: true` | Streams keys/metadata without document bodies (`false` by default). |
| *(unthrottled DCP default)* | `dcp.config.priority: high` *(default)* | Matches Java `dcp-client`'s unthrottled DCP stream priority. Set `medium` or `low` explicitly to throttle backfill on shared KV nodes. |

### Kafka Producer, Topics & Security

| Java Connect / Worker Property | `go-dcp-kafka` YAML | Notes |
|---|---|---|
| Worker `bootstrap.servers` | `kafka.brokers: ['b1:9092', 'b2:9092']` | Bare `host:port` addresses only (no `://` scheme, whitespace, or embedded `@` credentials). |
| `couchbase.topic` / `couchbase.collection.to.topic` | `kafka.collectionTopicMapping` | Keys match `scope.collection` first, then `collection`. `KafkaMessage.Topic` returned by `Mapper` overrides this map. |
| `couchbase.batch.size.max = 2000` | `kafka.producerBatchSize: 2000` *(default)* | Max message count per produce batch (`1..1,000,000`). |
| `producer.override.batch.size` | `kafka.producerBatchBytes: 1mb` *(default)* | Conservative RecordBatch v2 wire-size budget (max `1 GiB`). |
| `producer.override.linger.ms` | `kafka.producerBatchTickerDuration: 1s` *(default)* | Max wait before flushing a partially filled DCP micro-batch. |
| `producer.override.max.in.flight.requests.per.connection` | `kafka.concurrentRequest: 4` *(default)* | Max concurrent pipelined `WriteMessages` batches (`1..1024`). Set `1` for strictly sequential synchronous writes. |
| `producer.override.acks` | `kafka.requiredAcks: 1` *(default)* | `1` = leader ack (`0`/unset defaults to `1`), `-1` = all ISR (`all`). Metadata writers always enforce `-1` (`RequireAll`). |
| `producer.override.compression.type` | `kafka.compression: 0` *(default)* | `0`=None, `1`=Gzip, `2`=Snappy, `3`=Lz4, `4`=Zstd. |
| `producer.override.partitioner.class` *(Murmur2 default)* | `kafka.balancer: Hash` *(default)* | **Set `kafka.balancer: Murmur2Balancer`** if consumers rely on keys landing on the same partitions before and after cutover. |
| `producer.override.retries` | `kafka.producerMaxAttempts: math.MaxInt` *(default)* | Shutdown cancels tracked dials after a bounded drain timeout (15s default; `max(15s, writeTimeout+5s)` in finite mode). |
| `producer.override.request.timeout.ms` | `kafka.readTimeout: 30s`, `kafka.writeTimeout: 30s` | Admin RPCs (`Metadata`, `ListOffsets`, `DescribeConfigs`, `CreateTopics`) use `max(readTimeout, writeTimeout)`. |
| `producer.override.client.id` | `kafka.clientID` | Sent on both plaintext and TLS connections. |
| `metadata.max.age.ms` | `kafka.metadataTTL: 60s` *(default)* | Optional `kafka.metadataTopics` restricts cached topic metadata (mapped topics, `rejectionLog.topic`, and `kafka`/`connect` metadata topics are merged in automatically). |
| Worker `offset.storage.topic = connect-offsets` | `metadata.type: connect` + `metadata.config.topic` | `metadata.config.topic` defaults to `connect-offsets`. Verified to have `cleanup.policy` containing `compact` at startup. |
| Worker `offset.flush.interval.ms` | `checkpoint.interval: 60s` *(default)* | Native `go-dcp` periodic checkpoint save interval when `checkpoint.type: auto` *(default)*. Set `checkpoint.type: manual` to commit synchronously after every flushed batch. In-flight batches are always drained synchronously on rebalance and shutdown. |
| `security.protocol = SSL` / `SASL_SSL` | `kafka.secureConnection: true` | Minimum TLS 1.2. Requires an explicit CA (`rootCA`/`rootCAPath`/`interCA`/`interCAPath`) unless `kafka.tls.skipVerify: true` (OS root CAs are not loaded). |
| `ssl.truststore.location` | `kafka.rootCAPath` / `kafka.interCAPath` | Strict `$VAR`/`${VAR}` expansion (errors on unset variables) and strict PEM validation. Inline `rootCA`/`interCA` are redacted in logs. |
| `sasl.mechanism = SCRAM-SHA-512` / `SCRAM-SHA-256` | `kafka.scramAlgorithm: SHA512` *(default)* | Also supports `SHA256`. Pair with `kafka.scramUsername` and `kafka.scramPassword` (redacted in logs). Omit both for TLS-only / mTLS. |
| `errors.deadletterqueue.topic.name` | `kafka.rejectionLog.topic` | **Also** register `SetSinkResponseHandler(kafka.NewRejectionLogSinkResponseHandler())` in Go. Set `includeValue: true` to include UTF-8-safe truncated payloads. |

### Observability & Logging

| Java Connect Property | `go-dcp-kafka` YAML | Notes |
|---|---|---|
| JMX / Micrometer exporter | `api.port: 8080` *(default)*, `metric.path: /metrics` | Prometheus scrape endpoint exposing `cbgo_*` and `prometheus.DefaultGatherer` metrics. Set `api.disabled: true` to disable. |
| `connect-log4j.properties` | `logging.level` + `SetLogger(*slog.Logger)` | Structured `log/slog` logging. |

### Side-by-Side Example

**Before (Kafka Connect REST payload, with worker `offset.storage.topic=connect-offsets`):**

```json
{
  "name": "orders-source",
  "config": {
    "connector.class": "com.couchbase.connect.kafka.CouchbaseSourceConnector",
    "tasks.max": "4",
    "couchbase.seed.nodes": "cb1.internal,cb2.internal",
    "couchbase.bucket": "commerce",
    "couchbase.username": "sync-user",
    "couchbase.password": "${env:CB_PASSWORD}",
    "couchbase.scope": "shop",
    "couchbase.collections": "shop.orders,shop.customers",
    "couchbase.collection.to.topic": "shop.orders=orders-v1,shop.customers=customers-v1",
    "couchbase.source.handler": "com.couchbase.connect.kafka.handler.source.RawJsonSourceHandler",
    "couchbase.event.filter": "com.couchbase.connect.kafka.filter.AllPassFilter",
    "couchbase.stream.from": "SAVED_OFFSET_OR_BEGINNING",
    "couchbase.compression": "ENABLED",
    "couchbase.persistence.polling.interval": "100ms",
    "couchbase.batch.size.max": "2000",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
    "producer.override.compression.type": "lz4",
    "producer.override.acks": "all"
  }
}
```

**After (`config.yml` for in-place zero-refeed migration):**

```yaml
hosts:
  - cb1.internal:8091
  - cb2.internal:8091
username: sync-user
password: ${CB_PASSWORD}
bucketName: commerce
scopeName: shop
collectionNames:
  - orders
  - customers

checkpoint:
  type: auto # default; set "manual" to commit synchronously after every flushed batch
  interval: 60s # go-dcp default periodic save interval for checkpoint.type: auto
  autoReset: earliest

rollbackMitigation:
  interval: 1s # set 100ms to match Java connector's default polling cadence

dcp:
  config:
    priority: high
  group:
    name: orders-source # MUST match Java connector's "name" to reuse connect-offsets
    membership:
      type: couchbase

metadata:
  type: connect
  config:
    topic: connect-offsets # optional; defaults to "connect-offsets"

api:
  port: 8080

metric:
  path: /metrics

kafka:
  brokers:
    - kafka1.internal:9092
    - kafka2.internal:9092
  collectionTopicMapping:
    shop.orders: orders-v1
    shop.customers: customers-v1
  balancer: Murmur2Balancer # matches Java Kafka producer's default Murmur2 partitioner
  producerBatchSize: 2000
  producerBatchBytes: 1mb
  producerBatchTickerDuration: 1s
  concurrentRequest: 4
  requiredAcks: -1 # all ISR
  compression: 3 # 3 = LZ4
  passEventTimeToKafkaTime: false
  rejectionLog:
    topic: orders-dlq
    includeValue: false
```

## 3. Migrating Source Handlers, Filters & SMTs

> **Important:** `go-dcp-kafka`'s built-in `DefaultMapper` only emits mutations (`event.IsMutated`) and **discards deletions and expirations**. If your Java connector used `RawJsonSourceHandler` (or another handler emitting `null` tombstones on deletes/expirations), provide a custom `Mapper` via `SetMapper`.

The example below reproduces `RawJsonSourceHandler` (mutations + delete/expiration tombstones), a `Filter` skipping temporary keys, optional Couchbase metadata headers (`couchbase.headers` / `RawJsonWithMetadataSourceHandler` style), and a dead-letter handler:

```go
package main

import (
	"bytes"
	"strconv"

	dcpkafka "github.com/Trendyol/go-dcp-kafka"
	"github.com/Trendyol/go-dcp-kafka/couchbase"
	"github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
	sKafka "github.com/segmentio/kafka-go"
)

func mapper(event couchbase.Event) []message.KafkaMessage {
	// Equivalent to a custom Java Filter rejecting temporary documents.
	if bytes.HasPrefix(event.Key, []byte("tmp::")) {
		return nil
	}

	headers := []sKafka.Header{
		{Key: "couchbase.scope", Value: []byte(event.ScopeName)},
		{Key: "couchbase.collection", Value: []byte(event.CollectionName)},
		{Key: "couchbase.vbucket", Value: []byte(strconv.Itoa(int(event.VbID)))},
		{Key: "couchbase.seqno", Value: []byte(strconv.FormatUint(event.SeqNo, 10))},
		{Key: "couchbase.cas", Value: []byte(strconv.FormatUint(event.Cas, 10))},
	}

	if event.IsMutated {
		return []message.KafkaMessage{
			{
				Key:     event.Key,
				Value:   event.Value,
				Headers: headers,
				// Optional: set Topic to override kafka.collectionTopicMapping,
				// or EventTime (with kafka.passEventTimeToKafkaTime: true).
			},
		}
	}

	// Emit nil-value tombstone for deletions and expirations (matches RawJsonSourceHandler).
	// Return nil for event.IsExpired if your Java filter ignored expirations.
	if event.IsDeleted || event.IsExpired {
		return []message.KafkaMessage{
			{
				Key:     event.Key,
				Value:   nil, // note: event.Value carries the body if Couchbase delete-with-body was used
				Headers: headers,
			},
		}
	}

	return nil
}

func main() {
	connector, err := dcpkafka.NewConnectorBuilder("config.yml").
		SetMapper(mapper).
		SetSinkResponseHandler(kafka.NewRejectionLogSinkResponseHandler()).
		Build()
	if err != nil {
		panic(err)
	}

	defer connector.Close()
	connector.Start()
}
```

### Other Java Customizations

* **`DefaultSchemaSourceHandler` / Avro / Protobuf / JSON Schema:** Serialize the payload (including Confluent wire-format magic byte + schema ID if required by consumers) directly into `KafkaMessage.Value` inside `Mapper` or `SetBatchMapper`.
* **Batch enrichment & extended DCP fields:** Use `SetBatchMapper(func(*models.Batch) [][]message.KafkaMessage)` when you need a single external lookup per micro-batch or extended `models.BatchItem` fields beyond `couchbase.Event` (`Cas`, `RevNo`, `VbID`, `SeqNo`, `VbUuid`, `ScopeName`, `CollectionName`, `EventTime`), such as `Expiry`, `Flags`, `LockTime`, `DeleteTime`, `Datatype`, or XATTRs.
* **Fan-out (multi-topic / multi-record per document):** Return multiple `message.KafkaMessage` elements in the slice with distinct `Topic`, `Key`, or `Value` values (each automatically obeys `producerBatchSize` and `producerBatchBytes`).
* **Custom error handling & DLQ:** Implement `kafka.SinkResponseHandler` (`OnInit`, `OnSuccess`, `OnError`), or use `kafka.NewRejectionLogSinkResponseHandler()` (see [example/simple-rejection-log-sink-response-handler](../example/simple-rejection-log-sink-response-handler/main.go)). **Without** a registered `SinkResponseHandler`, any unrecoverable produce error **panics without acknowledging or committing** so DCP replays on restart.
* **Completion callbacks:** Attach a `segmentio/kafka-go` completion callback via `SetCompletionHandler` (see [example/default-completion](../example/default-completion/main.go)).
* **mTLS client certificates:** Load PEM bytes in Go (`os.ReadFile`) and set `cfg.Kafka.TLS = &config.TLS{Cert: certPEM, Key: keyPEM}` (tagged `yaml:"-"`).

## 4. Java Connector Features Without a Direct YAML Toggle

Plan for these differences before cutover:

* **Sink connector (`CouchbaseSinkConnector`):** `go-dcp-kafka` is a **source** connector only (Couchbase → Kafka).
* **Kafka Connect `Converter` / SMT / Schema Registry plugins:** Replace declarative plugin chains with Go code inside `Mapper` or `SetBatchMapper`.
* **Java producer idempotence / exactly-once (`enable.idempotence` / transactional source):** `go-dcp-kafka` uses `segmentio/kafka-go` and provides **at-least-once** delivery (FIFO offset ack strictly after Kafka produce succeeds; `checkpoint.type: auto` by default or `manual` for per-batch commits). Ensure downstream consumers are idempotent on `(topic, key)` / `cas`.
* **SASL mechanisms beyond SCRAM:** Only TLS/mTLS and `SCRAM-SHA-512` / `SCRAM-SHA-256` are built in (`PLAIN`, `OAUTHBEARER`, and Kerberos `GSSAPI` are not).
* **JKS / PKCS12 truststores & OS system root CAs:** Export CA certificates to PEM and reference them via `rootCAPath`/`interCAPath` (or inline `rootCA`/`interCA`). Setting `secureConnection: true` does **not** load OS system root CAs; you must supply an explicit CA unless `tls.skipVerify: true`.
* **`couchbase.black.hole.topic` & `couchbase.initial.offset.topic`:** Not needed; `go-dcp` advances checkpoints directly via `metadata.type` and `checkpoint.autoReset` / `checkpoint.initialOffsets`.
* **Analytics / metadata schema helpers & log redaction markers (`couchbase.redaction`):** Handle any custom payload redaction inside `Mapper`. Connector startup logs automatically redact `password`, `scramPassword`, `rootCA`, `interCA`, mTLS keys, and embedded URL credentials.

## 5. Checkpoint & Cutover Strategies

```mermaid
flowchart LR
    A["Choose Cutover Strategy"] --> B["A: In-Place connect-offsets (Zero Refeed)"]
    A --> C["B: Parallel Shadow Topic"]
    A --> D["C: Timestamp / latest / initialOffsets"]
    B --> E["Verify Lag, Partitions & Payloads"]
    C --> E
    D --> E
    E --> F["Retire Java Connector"]
```

### Strategy A — In-Place Cutover Using `connect-offsets` (Recommended, Zero Refeed)

`kafka-connect-couchbase` `4.x` stores one record per vBucket in Kafka Connect's compacted `offset.storage.topic` (default `connect-offsets`):

```text
Key:   ["<connectorName>",{"bucket":"<bucketName>","partition":"<vbID>"}]
Value: {"vbuuid":35895068670200,"collectionsManifestUid":0,"snapshotStartSeqno":0,"snapshotEndSeqno":7,"bySeqno":7}
```

When `metadata.type: connect` is enabled, `go-dcp-kafka`:
* Reads every partition of `connect-offsets` (or `metadata.config.topic`) using direct Kafka `Fetch` RPCs (cleanly handling compacted tail tombstones, `OffsetOutOfRange` retention advances, and transactional `ControlBatch` markers).
* Isolates offsets by **`(dcp.group.name, bucketName)`**, leaving all other connectors and buckets on the same `connect-offsets` topic untouched.
* Accepts both default keys (`couchbase.connector.name.in.offsets = false`) and keys containing `"connector": "<connectorName>"` (`couchbase.connector.name.in.offsets = true`).
* Writes updated checkpoints using pinned **`kafka.Murmur2Balancer{}`** (matching Kafka Connect's `DefaultPartitioner`), `RequiredAcks = RequireAll`, and `AllowAutoTopicCreation = false` — so for default keys, both the key bytes and partition number match Java's records identically and Kafka log compaction collapses old offsets in place.
* Leaves vBuckets without a saved Java offset (empty vBuckets with no prior mutations) at `seqNo = 0`, while resuming every checkpointed vBucket directly at Java's committed `(vbuuid, bySeqno, snapshotStartSeqno, snapshotEndSeqno)`.

#### Step-by-Step Zero-Refeed Cutover

1. **Pre-verify target config & ACLs:**
   * Confirm `dcp.group.name` matches the Java connector's exact `name` and `bucketName` matches `couchbase.bucket`.
   * Confirm `metadata.config.topic` matches the Connect worker's `offset.storage.topic` (omit if `connect-offsets`) and has `cleanup.policy` including `compact`.
   * Confirm the `go-dcp-kafka` Kafka principal has `Read`, `Write`, and `DescribeConfigs` ACLs on `connect-offsets` (topic `Create` permission is not required) plus `Write` on target data topics.
   * Set `kafka.balancer: Murmur2Balancer` if consumers require identical key-to-partition assignment.
   * Register a custom `Mapper` if downstream consumers expect delete/expiration tombstones or custom headers.

2. **Gracefully stop the Java connector (do NOT run both simultaneously):**
   ```bash
   # Kafka Connect 3.5+ (stops tasks and flushes final pending source offsets while preserving connect-offsets):
   curl -sf -X PUT "http://<connect-host>:8083/connectors/orders-source/stop"

   # Wait until connector.state == "STOPPED" and tasks == []:
   curl -sf "http://<connect-host>:8083/connectors/orders-source/status"
   ```
   > **Warning:** On Kafka Connect `3.6+`, do **not** call `DELETE /connectors/<name>/offsets` — that tombstones the saved offsets and forces a full refeed. On Kafka Connect `< 3.5` (where `/stop` does not exist), pause or delete the connector (`DELETE /connectors/<name>` removes only the connector config and preserves `connect-offsets`).

3. **(Optional) Snapshot current offsets before cutover** for auditability or rollback reference:
   ```bash
   curl -sf "http://<connect-host>:8083/connectors/orders-source/offsets" > orders-source-offsets-backup.json
   ```

4. **Start `go-dcp-kafka`:**
   Any mutations, updates, or deletions that occurred in Couchbase during the offline cutover gap between Step 2 and Step 4 are streamed automatically starting immediately after Java's last committed `bySeqno` on each vBucket, without re-emitting already-delivered documents.

5. **Verify clean resumption:**
   * Check `cbgo_total_lag_current` drains to `0`.
   * Confirm `cbgo_kafka_connector_message_total{result="success"}` rises only for post-cutover mutations (not a full bucket refeed) and `cbgo_kafka_connector_produce_error_total` stays `0`.
   * Confirm `cbgo_checkpoint_save_total` advances after new mutations arrive.
   * Once verified, remove the stopped Java connector definition (`DELETE /connectors/orders-source`).

#### Edge Cases & Notes for `metadata.type: connect`

* **`couchbase.connector.name.in.offsets = true`:** `go-dcp-kafka` reads these keys transparently and resumes without refeed. When saving subsequent updates, `go-dcp-kafka` writes canonical `["<groupName>",{"bucket":"<bucket>","partition":"<vb>"}]` keys (without `"connector"`). Cross-partition timestamp resolution ensures `go-dcp-kafka` always picks its own newer checkpoints on restart; however, if you plan to roll **back** to Java with `connector.name.in.offsets = true`, Java will only see the older keys containing `"connector"`.
* **Rolling back to Java Connect:** On default `connector.name.in.offsets = false`, Java can read `go-dcp-kafka`'s updated keys in `connect-offsets` directly. Keep in mind `go-dcp-kafka` writes `collectionsManifestUid: 1` (since `go-dcp`'s `CheckpointDocument` does not persist manifest UIDs) — test rollback in staging if your bucket relies on dynamic collection manifest transitions.
* **Legacy `kafka-connect-couchbase` `3.x` / early `4.0` offsets:** `connect` metadata requires `vbuuid`, `bySeqno`, `snapshotStartSeqno`, and `snapshotEndSeqno` to all be present in each offset record (records missing required fields or `{}` are marked `Corrupted: true` instead of being misread as valid `seqNo = 0`). If your topic still holds legacy records containing only `bySeqno`, upgrade/cycle the Java connector to flush full `4.x` offsets first, or use Strategy B or C.
* **Switching off `connect-offsets` later:** Once Kafka Connect is fully retired, you can keep `metadata.type: connect` indefinitely (it only needs the compacted Kafka topic, not a running Connect cluster), or later migrate checkpoints to `metadata.type: kafka` (note: `kafka` isolates by `groupName` only — use distinct `groupName` values across buckets sharing one topic) or `metadata.type: couchbase`.

### Strategy B — Parallel Shadow Topic Cutover

Safest when you want to verify payloads, serialization, and partition placement under live traffic before touching production consumers:

1. Create shadow target topics (e.g. `orders-v2`) with matching partition counts and `max.message.bytes`.
2. Deploy `go-dcp-kafka` with a **new** `dcp.group.name`, `metadata.type: kafka` (or `couchbase`), and `checkpoint.autoReset: earliest` targeting `orders-v2` while Java Connect continues serving `orders-v1`.
3. Wait until `cbgo_total_lag_current` reaches `0` and compare message counts, keys, headers, tombstones, and partition assignments against `orders-v1`.
4. Migrate downstream consumers to `orders-v2`, then stop and retire the Java connector.

### Strategy C — Timestamp, `latest`, or Explicit `initialOffsets` Cutover

Use this when `connect-offsets` is inaccessible, compacted with non-standard converters, or holds legacy `3.x` offsets without full snapshot fields:

* **Short overlap window (`timestamp`):** Stop Java Connect, note a UTC timestamp a few minutes prior to shutdown, and start `go-dcp-kafka` with a fresh `dcp.group.name` and:
  ```yaml
  checkpoint:
    autoReset: timestamp
    startTime: "2026-12-08T12:00:00Z"
  ```
  *(Or `checkpoint.autoReset: latest` if you only need mutations arriving after startup.)*
* **Exact manual handoff (`offsets`):** Export each vBucket's `{vbUUID, seqNo, startSeqNo, endSeqNo}` from `GET /connectors/<name>/offsets` and supply them via `checkpoint.autoReset: offsets` and `checkpoint.initialOffsets` (in YAML or Go struct, keyed by vBucket ID).

## 6. Observability & Resource Sizing

Update Prometheus scrape targets, Grafana dashboards, and alerts from Kafka Connect JMX/Micrometer names to `go-dcp` / `go-dcp-kafka` metrics (default `http://<pod>:8080/metrics`; full table in [README.md](../README.md#metrics)):

* **Throughput & bytes:** `rate(cbgo_kafka_connector_message_total[5m])` and `rate(cbgo_kafka_connector_message_bytes_total[5m])` (labels: `result`, `topic`; capped at 1,000 unique topics with `__other__` overflow).
* **Batch requests & errors:** `rate(cbgo_kafka_connector_batch_request_total[5m])` (`result` = `success` | `error`), `rate(cbgo_kafka_connector_produce_error_total[5m])` (`reason` = `message_too_large` | `timeout` | `authorization` | `leader_not_available` | `canceled` | `other`), and `cbgo_kafka_connector_batch_split_total`.
* **Tail latency (p95 / p99):** `histogram_quantile(0.99, rate(cbgo_kafka_connector_batch_produce_duration_seconds_bucket[5m]))`, `cbgo_kafka_connector_latency_seconds`, `cbgo_kafka_connector_mapper_duration_seconds`, and `go-dcp`'s `cbgo_offset_write_latency_ms_current`.
* **Pipeline saturation & backpressure:** `cbgo_kafka_connector_batch_in_flight_current`, `cbgo_kafka_connector_pipeline_pending_acks_current`, `cbgo_kafka_connector_pipeline_slot_wait_total`, `cbgo_kafka_connector_pipeline_key_conflict_wait_total`, and `cbgo_kafka_connector_writer_pool_size_current`.
* **DCP input & skipped events:** `go-dcp` per-vBucket counters (`cbgo_mutation_total`, `cbgo_deletion_total`, `cbgo_expiration_total`) and `cbgo_kafka_connector_event_skipped_total`.
* **Dead-letter / rejection log:** `cbgo_kafka_connector_rejection_log_total` (`result` = `success` | `error`) and `cbgo_kafka_connector_rejection_log_truncated_total`.
* **DCP lag, commits & rebalances:** `cbgo_kafka_connector_last_produce_timestamp_seconds`, plus `go-dcp` metrics (`cbgo_total_lag_current`, `cbgo_lag_current`, `cbgo_rebalancing_current`, `cbgo_checkpoint_save_total`).

**Container sizing:** In 1M-document single-session benchmarks (`producerBatchSize: 2000`, `producerBatchBytes: 1mb`, `concurrentRequest: 4`, `dcp.bufferSize: 4mb`, `dcp.config.priority: high`), a single `go-dcp-kafka` instance used **`43.8 MiB` avg / `49.2 MiB` peak** working-set memory and `2.29` CPU cores at `312.4k docs/s` (vs. `699.5 MiB` avg / `865.6 MiB` peak and `3.22` cores at `119.0k docs/s` for default Java `kafka-connect-couchbase` `4.3.9`). Start pods with comfortable headroom (e.g. `256–512 MiB` memory limit) and scale up if documents are large, `producerBatchBytes` / `concurrentRequest` are increased, or `dcp.prefetch.enabled: true` is enabled.

## 7. Pre-Cutover Checklist & Common Pitfalls

* [ ] For in-place `metadata.type: connect` cutover, `dcp.group.name` matches the Java connector's exact `name` and `bucketName` matches `couchbase.bucket`.
* [ ] The Java connector is **fully stopped** (`STOPPED`, `tasks: []`) before starting `go-dcp-kafka`, and `DELETE /connectors/<name>/offsets` was **not** called.
* [ ] `metadata.config.topic` matches the Connect worker's `offset.storage.topic` (default `connect-offsets`) and is configured with `cleanup.policy` containing `compact`.
* [ ] `kafka.balancer: Murmur2Balancer` is set if downstream consumers rely on identical key-to-partition placement across the cutover.
* [ ] A custom `Mapper` is registered via `SetMapper` if consumers expect delete/expiration tombstones (`DefaultMapper` skips them) or `x-couchbase` headers.
* [ ] `kafka.brokers` contains bare `host:port` addresses without URL schemes (`kafka://`), whitespace, or embedded `@` credentials.
* [ ] If `kafka.secureConnection: true`, an explicit PEM CA (`rootCA`/`rootCAPath`/`interCA`/`interCAPath`) is configured (unless `kafka.tls.skipVerify: true`), and all `$VAR`/`${VAR}` references in `rootCAPath`/`interCAPath` are set.
* [ ] If using rejection logs, **both** `kafka.rejectionLog.topic` **and** `SetSinkResponseHandler(kafka.NewRejectionLogSinkResponseHandler())` are configured.
* [ ] `kafka.requiredAcks` (`1` default vs. `-1` for ISR durability) and `rollbackMitigation.interval` (`1s` default vs. Java's `100ms`) match your durability SLA.
* [ ] `dcp.config.priority` (`high` default) is lowered to `medium` or `low` if you want to throttle initial backfill on shared Couchbase KV clusters.
* [ ] Prometheus alerts and Grafana dashboards are updated to `cbgo_*` metrics (see [example/grafana](../example/grafana)).

Back to [README.md](../README.md).
