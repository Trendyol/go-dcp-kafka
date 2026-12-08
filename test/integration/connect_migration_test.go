package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	dcpkafka "github.com/Trendyol/go-dcp-kafka"
	"github.com/Trendyol/go-dcp-kafka/config"
	"github.com/Trendyol/go-dcp-kafka/couchbase"
	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/segmentio/kafka-go"
)

const (
	defaultConnectOffsetsTopic = "connect-offsets"
	javaCouchbaseSourceClass   = "com.couchbase.connect.kafka.CouchbaseSourceConnector"
)

type connectPartitionFetcher interface {
	FetchPartitionMessages(
		ctx context.Context,
		topic string,
		partition int,
		startOffset int64,
		lastOffset int64,
		emit func(kafka.Message) bool,
	) error
}

func connectHTTPDo(method, rawURL string, payload any) (int, []byte, error) {
	var body io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, rawURL, body)
	if err != nil {
		return 0, nil, err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	hc := &http.Client{Timeout: 15 * time.Second}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	data, readErr := io.ReadAll(resp.Body)
	return resp.StatusCode, data, readErr
}

func waitForConnectReady(t *testing.T, env testEnv) {
	t.Helper()
	waitFor(t, 2*time.Minute, "kafka-connect REST API and Couchbase plugin ready", func() bool {
		code, body, err := connectHTTPDo(http.MethodGet, env.connectURL+"/connector-plugins", nil)
		if err != nil || code != http.StatusOK {
			return false
		}
		return strings.Contains(string(body), javaCouchbaseSourceClass)
	})
}

func startJavaCouchbaseConnector(
	t *testing.T,
	env testEnv,
	connectorName string,
	bucket string,
	topic string,
	connectorNameInOffsets bool,
) {
	t.Helper()
	payload := map[string]any{
		"name": connectorName,
		"config": map[string]string{
			"connector.class":                        javaCouchbaseSourceClass,
			"tasks.max":                              "2",
			"couchbase.seed.nodes":                   "couchbase",
			"couchbase.bucket":                       bucket,
			"couchbase.username":                     env.cbUser,
			"couchbase.password":                     env.cbPass,
			"couchbase.topic":                        topic,
			"couchbase.source.handler":               "com.couchbase.connect.kafka.handler.source.RawJsonSourceHandler",
			"couchbase.event.filter":                 "com.couchbase.connect.kafka.filter.AllPassFilter",
			"couchbase.stream.from":                  "BEGINNING",
			"couchbase.persistence.polling.interval": "0",
			"couchbase.connector.name.in.offsets":    strconv.FormatBool(connectorNameInOffsets),
			"key.converter":                          "org.apache.kafka.connect.storage.StringConverter",
			"value.converter":                        "org.apache.kafka.connect.converters.ByteArrayConverter",
		},
	}

	code, body, err := connectHTTPDo(http.MethodPost, env.connectURL+"/connectors", payload)
	if err != nil || (code != http.StatusCreated && code != http.StatusOK) {
		t.Fatalf("POST /connectors(%s) failed: status=%d err=%v body=%s", connectorName, code, err, string(body))
	}

	t.Cleanup(func() {
		_, _, _ = connectHTTPDo(http.MethodDelete, env.connectURL+"/connectors/"+url.PathEscape(connectorName), nil)
	})

	statusURL := env.connectURL + "/connectors/" + url.PathEscape(connectorName) + "/status"
	waitFor(t, 60*time.Second, "java connector "+connectorName+" RUNNING", func() bool {
		sc, sBody, sErr := connectHTTPDo(http.MethodGet, statusURL, nil)
		if sErr != nil || sc != http.StatusOK {
			return false
		}
		var st struct {
			Connector struct {
				State string `json:"state"`
			} `json:"connector"`
			Tasks []struct {
				State string `json:"state"`
			} `json:"tasks"`
		}
		if json.Unmarshal(sBody, &st) != nil {
			return false
		}
		if st.Connector.State != "RUNNING" || len(st.Tasks) == 0 {
			return false
		}
		for _, task := range st.Tasks {
			if task.State != "RUNNING" {
				return false
			}
		}
		return true
	})
}

func stopJavaCouchbaseConnector(t *testing.T, env testEnv, connectorName string) {
	t.Helper()
	escaped := url.PathEscape(connectorName)
	code, body, err := connectHTTPDo(http.MethodPut, env.connectURL+"/connectors/"+escaped+"/stop", nil)
	if err != nil || (code != http.StatusAccepted && code != http.StatusNoContent && code != http.StatusOK) {
		t.Fatalf("PUT /connectors/%s/stop failed: status=%d err=%v body=%s", connectorName, code, err, string(body))
	}

	statusURL := env.connectURL + "/connectors/" + escaped + "/status"
	waitFor(t, 45*time.Second, "java connector "+connectorName+" STOPPED", func() bool {
		sc, sBody, sErr := connectHTTPDo(http.MethodGet, statusURL, nil)
		if sErr != nil || sc != http.StatusOK {
			return false
		}
		var st struct {
			Connector struct {
				State string `json:"state"`
			} `json:"connector"`
			Tasks []struct {
				State string `json:"state"`
			} `json:"tasks"`
		}
		if json.Unmarshal(sBody, &st) != nil {
			return false
		}
		return st.Connector.State == "STOPPED" && len(st.Tasks) == 0
	})

	// Deleting the connector removes its config while preserving its committed offsets in connect-offsets.
	delCode, delBody, delErr := connectHTTPDo(http.MethodDelete, env.connectURL+"/connectors/"+escaped, nil)
	if delErr != nil || (delCode != http.StatusNoContent && delCode != http.StatusOK && delCode != http.StatusNotFound) {
		t.Fatalf("DELETE /connectors/%s failed: status=%d err=%v body=%s", connectorName, delCode, delErr, string(delBody))
	}
}

func fetchPartitionEndOffsets(t *testing.T, env testEnv, topic string) map[int]int64 {
	t.Helper()
	cl, err := gKafka.NewClientWithError(&config.Connector{
		Kafka: config.Kafka{Brokers: env.kafkaBrokers, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second},
	})
	if err != nil {
		t.Fatalf("NewClientWithError: %v", err)
	}
	defer func() { _ = cl.(io.Closer).Close() }()

	parts, err := cl.GetPartitions(topic)
	if err != nil {
		t.Fatalf("GetPartitions(%s): %v", topic, err)
	}
	offs, err := cl.GetEndOffsets(topic, parts)
	if err != nil {
		t.Fatalf("GetEndOffsets(%s): %v", topic, err)
	}
	out := make(map[int]int64, len(offs))
	for _, po := range offs {
		if po.Error != nil {
			t.Fatalf("GetEndOffsets(%s) partition %d: %v", topic, po.Partition, po.Error)
		}
		out[po.Partition] = po.LastOffset
	}
	return out
}

func readMessagesSince(t *testing.T, env testEnv, topic string, startOffsets map[int]int64) []kafka.Message {
	t.Helper()
	cl, err := gKafka.NewClientWithError(&config.Connector{
		Kafka: config.Kafka{Brokers: env.kafkaBrokers, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second},
	})
	if err != nil {
		t.Fatalf("NewClientWithError: %v", err)
	}
	defer func() { _ = cl.(io.Closer).Close() }()

	fetcher := cl.(connectPartitionFetcher)
	endOffsets := fetchPartitionEndOffsets(t, env, topic)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var all []kafka.Message
	for part, last := range endOffsets {
		start := startOffsets[part]
		if last <= 0 || start >= last {
			continue
		}
		if fErr := fetcher.FetchPartitionMessages(ctx, topic, part, start, last, func(m kafka.Message) bool {
			if m.Offset >= start {
				all = append(all, m)
			}
			return m.Offset+1 < last
		}); fErr != nil {
			t.Fatalf("FetchPartitionMessages(%s, p=%d, %d..%d): %v", topic, part, start, last, fErr)
		}
	}
	return all
}

func readConnectorOffsetsFromTopic(t *testing.T, env testEnv, topic, connectorName, bucket string) (map[uint16]uint64, []kafka.Message) {
	t.Helper()
	msgs := readMessagesSince(t, env, topic, map[int]int64{})
	prefix := fmt.Sprintf(`[%q,`, connectorName)
	byVB := make(map[uint16]uint64)
	var matched []kafka.Message
	for _, m := range msgs {
		keyStr := string(m.Key)
		if !strings.HasPrefix(keyStr, prefix) {
			continue
		}
		var pair []json.RawMessage
		if json.Unmarshal(m.Key, &pair) != nil || len(pair) != 2 {
			continue
		}
		var name string
		var partObj struct {
			Bucket    string `json:"bucket"`
			Partition string `json:"partition"`
		}
		if json.Unmarshal(pair[0], &name) != nil || name != connectorName {
			continue
		}
		if json.Unmarshal(pair[1], &partObj) != nil || partObj.Bucket != bucket {
			continue
		}
		vb64, err := strconv.ParseUint(partObj.Partition, 10, 16)
		if err != nil {
			continue
		}
		matched = append(matched, m)
		if len(m.Value) == 0 {
			delete(byVB, uint16(vb64))
			continue
		}
		var valObj struct {
			BySeqNo int64 `json:"bySeqno"`
		}
		if json.Unmarshal(m.Value, &valObj) == nil {
			byVB[uint16(vb64)] = uint64(valObj.BySeqNo)
		}
	}
	return byVB, matched
}

func waitForMessagesSince(
	t *testing.T,
	env testEnv,
	topic string,
	startOffsets map[int]int64,
	timeout time.Duration,
	desc string,
	ready func([]kafka.Message) bool,
) []kafka.Message {
	t.Helper()
	var latest []kafka.Message
	waitFor(t, timeout, desc, func() bool {
		latest = readMessagesSince(t, env, topic, startOffsets)
		return ready(latest)
	})
	return latest
}

func countDistinctKeys(msgs []kafka.Message, prefix string) int {
	seen := make(map[string]struct{})
	for _, m := range msgs {
		k := string(m.Key)
		if strings.HasPrefix(k, prefix) {
			seen[k] = struct{}{}
		}
	}
	return len(seen)
}

func assertNoRefeedAfterJavaCutover(t *testing.T, msgs []kafka.Message, wantUpdates, wantDeletes, wantNew, wantLive int) {
	t.Helper()
	updates := make(map[string]string)
	deletes := make(map[string]struct{})
	newDocs := make(map[string]struct{})
	liveDocs := make(map[string]struct{})

	for _, m := range msgs {
		key := string(m.Key)
		val := string(m.Value)
		switch {
		case strings.HasPrefix(key, "p1-keep-"):
			t.Fatalf("unexpected refeed of unchanged phase-1 key %q (value=%q)", key, val)
		case strings.HasPrefix(key, "p1-update-"):
			if strings.Contains(val, `"phase":1`) {
				t.Fatalf("unexpected refeed of stale phase-1 value for updated key %q: %q", key, val)
			}
			updates[key] = val
		case strings.HasPrefix(key, "p1-delete-"):
			if len(m.Value) > 0 {
				t.Fatalf("unexpected non-tombstone value for deleted key %q: %q", key, val)
			}
			deletes[key] = struct{}{}
		case strings.HasPrefix(key, "p2-new-"):
			newDocs[key] = struct{}{}
		case strings.HasPrefix(key, "p2-live-"):
			liveDocs[key] = struct{}{}
		}
	}

	if len(updates) != wantUpdates || len(deletes) != wantDeletes || len(newDocs) != wantNew || len(liveDocs) != wantLive {
		t.Fatalf(
			"unexpected post-cutover counts: updates=%d/%d deletes=%d/%d new=%d/%d live=%d/%d (total msgs=%d)",
			len(updates), wantUpdates, len(deletes), wantDeletes, len(newDocs), wantNew, len(liveDocs), wantLive, len(msgs),
		)
	}
	for k, v := range updates {
		if !strings.Contains(v, `"phase":2`) {
			t.Fatalf("expected updated key %q to carry phase 2 payload, got %q", k, v)
		}
	}
}

func runJavaMigrationPhase1(
	t *testing.T,
	env testEnv,
	agent *cbAgent,
	connectorName string,
	outTopic string,
	keepCount int,
	updateCount int,
	deleteCount int,
	connectorNameInOffsets bool,
) (map[int]int64, []kafka.Message) {
	t.Helper()
	expectedVBSeq := make(map[uint16]uint64)
	recordTok := func(key, payload string) {
		tok := agent.upsertWithToken(t, "_default", "_default", key, []byte(payload), 0)
		if tok.SeqNo == 0 {
			t.Fatalf("expected non-zero MutationToken.SeqNo for %q", key)
		}
		if uint64(tok.SeqNo) > expectedVBSeq[tok.VbID] {
			expectedVBSeq[tok.VbID] = uint64(tok.SeqNo)
		}
	}
	for i := range keepCount {
		recordTok(fmt.Sprintf("p1-keep-%02d", i), fmt.Sprintf(`{"phase":1,"kind":"keep","i":%d}`, i))
	}
	for i := range updateCount {
		recordTok(fmt.Sprintf("p1-update-%02d", i), fmt.Sprintf(`{"phase":1,"kind":"update","i":%d}`, i))
	}
	for i := range deleteCount {
		recordTok(fmt.Sprintf("p1-delete-%02d", i), fmt.Sprintf(`{"phase":1,"kind":"delete","i":%d}`, i))
	}

	startJavaCouchbaseConnector(t, env, connectorName, "live-test", outTopic, connectorNameInOffsets)

	totalP1 := keepCount + updateCount + deleteCount
	waitForMessagesSince(t, env, outTopic, map[int]int64{}, 60*time.Second, "java phase-1 delivery", func(msgs []kafka.Message) bool {
		return countDistinctKeys(msgs, "p1-") >= totalP1
	})

	var rawOffsetMsgs []kafka.Message
	waitFor(t, 45*time.Second, "java connector offsets flushed to connect-offsets", func() bool {
		committed, matched := readConnectorOffsetsFromTopic(t, env, defaultConnectOffsetsTopic, connectorName, "live-test")
		rawOffsetMsgs = matched
		for vb, wantSeq := range expectedVBSeq {
			if committed[vb] < wantSeq {
				return false
			}
		}
		return true
	})

	stopJavaCouchbaseConnector(t, env, connectorName)
	t.Logf(
		"java connector %q committed %d vBuckets (sample key=%s value=%s)",
		connectorName, len(expectedVBSeq), string(rawOffsetMsgs[0].Key), string(rawOffsetMsgs[0].Value),
	)
	return fetchPartitionEndOffsets(t, env, outTopic), rawOffsetMsgs
}

func migrationMapper(event couchbase.Event) []message.KafkaMessage {
	if event.IsDeleted || event.IsExpired {
		return []message.KafkaMessage{{Key: event.Key, Value: nil}}
	}
	if !event.IsMutated {
		return nil
	}
	return []message.KafkaMessage{{Key: event.Key, Value: event.Value}}
}

func assertConnectOffsetPartitionParity(t *testing.T, javaOffsetMsgs, allOffsetMsgs []kafka.Message) {
	t.Helper()
	type pos struct {
		partition int
		maxOffset int64
	}
	javaPos := make(map[string]pos, len(javaOffsetMsgs))
	for _, m := range javaOffsetMsgs {
		k := string(m.Key)
		prev, ok := javaPos[k]
		if !ok || m.Offset > prev.maxOffset {
			javaPos[k] = pos{partition: m.Partition, maxOffset: m.Offset}
		}
	}
	updatedInPlace := 0
	for _, m := range allOffsetMsgs {
		jp, existed := javaPos[string(m.Key)]
		if !existed {
			continue
		}
		if m.Partition != jp.partition {
			t.Fatalf("offset key %s partitioned differently: java=%d go=%d", string(m.Key), jp.partition, m.Partition)
		}
		if m.Offset > jp.maxOffset {
			updatedInPlace++
		}
	}
	if updatedInPlace == 0 {
		t.Fatal("expected go-dcp-kafka to update at least one existing Java connect-offsets key in place")
	}
}

func startGoConnectorWithConnectMetadata(t *testing.T, env testEnv, groupName, outTopic string) func() {
	t.Helper()
	cfg := baseLiveConfig(env, "live-test", groupName, pickFreePort(t), config.Kafka{
		CollectionTopicMapping: map[string]string{"_default": outTopic},
	})
	// Leave Metadata.Config empty to verify the default "connect-offsets" topic matches Kafka Connect.
	cfg.Dcp.Metadata = dcpConfig.Metadata{
		Type:     dcpkafka.MetadataTypeConnect,
		ReadOnly: false,
	}
	conn, err := dcpkafka.NewConnectorBuilder(cfg).SetMapper(migrationMapper).Build()
	if err != nil {
		t.Fatalf("Build go-dcp-kafka with connect metadata: %v", err)
	}
	return startConnectorAsync(t, conn)
}

func TestJavaConnectorToGoDcpKafkaMigrationWithoutRefeed(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	waitForConnectReady(t, env)

	t.Run("default_offset_key", func(t *testing.T) {
		cbFlushBucket(t, env, "live-test")
		outTopic := uniqueName("migrate-out")
		createKafkaTopic(t, env, outTopic, 4, false, 1048588)

		// Seed an unrelated connector entry in the shared connect-offsets topic to prove isolation.
		otherConnector := uniqueName("other-java-conn")
		otherKey := fmt.Sprintf(`[%q,{"bucket":"live-test","partition":"0"}]`, otherConnector)
		otherVal := `{"bySeqno":98765,"vbuuid":12345,"snapshotStartSeqno":98765,"snapshotEndSeqno":98765,"collectionsManifestUid":0}`
		seedW := &kafka.Writer{Addr: kafka.TCP(env.kafkaBrokers...), Topic: defaultConnectOffsetsTopic, Balancer: kafka.Murmur2Balancer{}}
		seedCtx, seedCancel := context.WithTimeout(context.Background(), 10*time.Second)
		seedErr := seedW.WriteMessages(seedCtx, kafka.Message{Key: []byte(otherKey), Value: []byte(otherVal)})
		seedCancel()
		_ = seedW.Close()
		if seedErr != nil {
			t.Fatalf("seed unrelated connector offset: %v", seedErr)
		}

		agent := newCBAgent(t, env, "live-test")
		connectorName := uniqueName("cb-migrate")

		const (
			keepCount   = 40
			updateCount = 10
			deleteCount = 10
			newCount    = 25
			liveCount   = 5
			phase3Count = 10
		)

		// Phase 1: Official Java kafka-connect-couchbase streams initial docs, flushes offsets, then stops.
		cutoverOffsets, javaOffsetMsgs := runJavaMigrationPhase1(
			t, env, agent, connectorName, outTopic, keepCount, updateCount, deleteCount, false,
		)

		// Offline gap: mutate/delete phase-1 docs and insert new docs while neither connector is running.
		for i := range updateCount {
			key := fmt.Sprintf("p1-update-%02d", i)
			val := fmt.Appendf(nil, `{"phase":2,"updated":true,"i":%d}`, i)
			agent.upsert(t, "_default", "_default", key, val, 0)
		}
		for i := range deleteCount {
			agent.remove(t, "_default", "_default", fmt.Sprintf("p1-delete-%02d", i))
		}
		for i := range newCount {
			key := fmt.Sprintf("p2-new-%02d", i)
			val := fmt.Appendf(nil, `{"phase":2,"new":true,"i":%d}`, i)
			agent.upsert(t, "_default", "_default", key, val, 0)
		}

		// Phase 2: go-dcp-kafka takes over using the exact Java connector name and connect-offsets checkpoints.
		stopGo := startGoConnectorWithConnectMetadata(t, env, connectorName, outTopic)
		waitForMessagesSince(t, env, outTopic, cutoverOffsets, 60*time.Second, "go-dcp-kafka gap catch-up", func(msgs []kafka.Message) bool {
			return countDistinctKeys(msgs, "p1-update-") == updateCount &&
				countDistinctKeys(msgs, "p1-delete-") == deleteCount &&
				countDistinctKeys(msgs, "p2-new-") == newCount
		})

		for i := range liveCount {
			key := fmt.Sprintf("p2-live-%02d", i)
			val := fmt.Appendf(nil, `{"phase":2,"live":true,"i":%d}`, i)
			agent.upsert(t, "_default", "_default", key, val, 0)
		}
		waitForMessagesSince(t, env, outTopic, cutoverOffsets, 45*time.Second, "go-dcp-kafka live delivery", func(msgs []kafka.Message) bool {
			return countDistinctKeys(msgs, "p2-live-") == liveCount
		})

		// Brief settle window so any erroneous background refeed would be observed before stopping.
		time.Sleep(1 * time.Second)
		phase2Msgs := readMessagesSince(t, env, outTopic, cutoverOffsets)
		stopGo()

		assertNoRefeedAfterJavaCutover(t, phase2Msgs, updateCount, deleteCount, newCount, liveCount)

		// Verify go-dcp-kafka updates existing connect-offsets keys on the exact same Kafka partition
		// as Java Kafka Connect's DefaultPartitioner (Murmur2) so log compaction collapses old offsets.
		_, allOffsetMsgs := readConnectorOffsetsFromTopic(t, env, defaultConnectOffsetsTopic, connectorName, "live-test")
		assertConnectOffsetPartitionParity(t, javaOffsetMsgs, allOffsetMsgs)

		// Verify unrelated connector's offset in connect-offsets stayed untouched.
		otherCommitted, _ := readConnectorOffsetsFromTopic(t, env, defaultConnectOffsetsTopic, otherConnector, "live-test")
		if otherCommitted[0] != 98765 {
			t.Fatalf("unrelated connector offset modified: got %d, want 98765", otherCommitted[0])
		}

		// Phase 3: Restart go-dcp-kafka to verify checkpoints it saved back to connect-offsets resume without refeed.
		phase3Offsets := fetchPartitionEndOffsets(t, env, outTopic)
		for i := range phase3Count {
			key := fmt.Sprintf("p3-after-%02d", i)
			val := fmt.Appendf(nil, `{"phase":3,"i":%d}`, i)
			agent.upsert(t, "_default", "_default", key, val, 0)
		}
		agent.upsert(t, "_default", "_default", "p2-new-00", []byte(`{"phase":3,"updated":true}`), 0)

		stopGo3 := startGoConnectorWithConnectMetadata(t, env, connectorName, outTopic)
		waitForMessagesSince(t, env, outTopic, phase3Offsets, 60*time.Second, "go-dcp-kafka phase-3 resume", func(msgs []kafka.Message) bool {
			hasUpdated := false
			for _, m := range msgs {
				if string(m.Key) == "p2-new-00" && strings.Contains(string(m.Value), `"phase":3`) {
					hasUpdated = true
				}
			}
			return hasUpdated && countDistinctKeys(msgs, "p3-after-") == phase3Count
		})
		time.Sleep(1 * time.Second)
		phase3Msgs := readMessagesSince(t, env, outTopic, phase3Offsets)
		stopGo3()

		for _, m := range phase3Msgs {
			key := string(m.Key)
			if strings.HasPrefix(key, "p1-") || strings.HasPrefix(key, "p2-live-") ||
				(strings.HasPrefix(key, "p2-new-") && key != "p2-new-00") {
				t.Fatalf("unexpected refeed on phase-3 go-dcp-kafka restart: key=%q value=%q", key, string(m.Value))
			}
		}
	})

	t.Run("connector_name_in_offsets", func(t *testing.T) {
		cbFlushBucket(t, env, "live-test")
		outTopic := uniqueName("migrate-out-cname")
		createKafkaTopic(t, env, outTopic, 2, false, 1048588)

		agent := newCBAgent(t, env, "live-test")
		connectorName := uniqueName("cb-migrate-cname")

		cutoverOffsets, rawOffsetMsgs := runJavaMigrationPhase1(t, env, agent, connectorName, outTopic, 15, 3, 2, true)
		wantField := fmt.Sprintf(`"connector":%q`, connectorName)
		if !strings.Contains(string(rawOffsetMsgs[0].Key), wantField) {
			t.Fatalf("expected Java connector offset key to contain %s, got %s", wantField, string(rawOffsetMsgs[0].Key))
		}

		for i := range 3 {
			key := fmt.Sprintf("p1-update-%02d", i)
			agent.upsert(t, "_default", "_default", key, fmt.Appendf(nil, `{"phase":2,"i":%d}`, i), 0)
		}
		for i := range 2 {
			agent.remove(t, "_default", "_default", fmt.Sprintf("p1-delete-%02d", i))
		}
		for i := range 8 {
			key := fmt.Sprintf("p2-new-%02d", i)
			agent.upsert(t, "_default", "_default", key, fmt.Appendf(nil, `{"phase":2,"i":%d}`, i), 0)
		}

		stopGo := startGoConnectorWithConnectMetadata(t, env, connectorName, outTopic)
		waitForMessagesSince(t, env, outTopic, cutoverOffsets, 60*time.Second, "go-dcp-kafka cutover cname", func(msgs []kafka.Message) bool {
			return countDistinctKeys(msgs, "p1-update-") == 3 &&
				countDistinctKeys(msgs, "p1-delete-") == 2 &&
				countDistinctKeys(msgs, "p2-new-") == 8
		})
		time.Sleep(1 * time.Second)
		phase2Msgs := readMessagesSince(t, env, outTopic, cutoverOffsets)
		stopGo()

		assertNoRefeedAfterJavaCutover(t, phase2Msgs, 3, 2, 8, 0)
	})
}
