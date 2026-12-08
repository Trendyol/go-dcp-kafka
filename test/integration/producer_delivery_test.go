package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dcpkafka "github.com/Trendyol/go-dcp-kafka"
	"github.com/Trendyol/go-dcp-kafka/config"
	"github.com/Trendyol/go-dcp-kafka/couchbase"
	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	dcpCouchbase "github.com/Trendyol/go-dcp/couchbase"
	dcpMetadata "github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/segmentio/kafka-go"
)

func TestBrokerMessageSizeTooLargeBisectionAndDLQIncludeValue(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)

	t.Run("bisects multi-message batch without handler preserving order", func(t *testing.T) {
		cbFlushBucket(t, env, "live-test")
		topic := uniqueName("bisect-ok")
		// Tight max.message.bytes forces broker MESSAGE_TOO_LARGE on the 6x1500B (~9 KiB) batch.
		createKafkaTopic(t, env, topic, 1, false, 4096)

		agent := newCBAgent(t, env, "live-test")
		agent.upsert(t, "_default", "_default", "seed-doc", []byte(`{"seed":true}`), 0)

		payload := strings.Repeat("p", 1450)
		cfg := baseLiveConfig(env, "live-test", uniqueName("grp-bisect-ok"), pickFreePort(t), config.Kafka{
			CollectionTopicMapping: map[string]string{"_default": topic},
			ProducerBatchSize:      100,
			ProducerBatchBytes:     "1mb",
			ProducerMaxAttempts:    1,
		})
		conn, err := dcpkafka.NewConnectorBuilder(cfg).
			SetMapper(func(e couchbase.Event) []message.KafkaMessage {
				if !e.IsMutated {
					return nil
				}
				out := make([]message.KafkaMessage, 6)
				for i := range out {
					out[i] = message.KafkaMessage{
						Key:   []byte(fmt.Sprintf("seq-%d", i)),
						Value: []byte(fmt.Sprintf(`{"i":%d,"pad":"%s"}`, i, payload)),
					}
				}
				return out
			}).Build()
		if err != nil {
			t.Fatalf("Build connector: %v", err)
		}
		stop := startConnectorAsync(t, conn)

		msgs := consumeTopicUntil(t, env, topic, 1, 45*time.Second, func(batch []kafka.Message) bool {
			return len(batch) >= 6
		})
		gotKeys := make([]string, 6)
		for i := range 6 {
			gotKeys[i] = string(msgs[i].Key)
		}
		wantKeys := []string{"seq-0", "seq-1", "seq-2", "seq-3", "seq-4", "seq-5"}
		if !slices.Equal(gotKeys, wantKeys) {
			t.Fatalf("bisected delivery order mismatch: got %v want %v", gotKeys, wantKeys)
		}
		stop()
	})

	t.Run("isolates oversized sibling to DLQ with IncludeValue true", func(t *testing.T) {
		cbFlushBucket(t, env, "live-test")
		targetTopic := uniqueName("bisect-target")
		dlqTopic := uniqueName("bisect-dlq")
		createKafkaTopic(t, env, targetTopic, 1, false, 4096)
		createKafkaTopic(t, env, dlqTopic, 1, false, 1048588)

		agent := newCBAgent(t, env, "live-test")
		agent.upsert(t, "_default", "_default", "seed-mixed", []byte(`{"seed":true}`), 0)

		okPayload := []byte(strings.Repeat("v", 1450))
		bigPayload := []byte(`{"marker":"too-large","pad":"` + strings.Repeat("z", 8192) + `"}`)

		cfg := baseLiveConfig(env, "live-test", uniqueName("grp-bisect-dlq"), pickFreePort(t), config.Kafka{
			CollectionTopicMapping: map[string]string{"_default": targetTopic},
			ProducerBatchSize:      100,
			ProducerBatchBytes:     "1mb",
			ProducerMaxAttempts:    1,
			RejectionLog: config.RejectionLog{
				Topic:        dlqTopic,
				IncludeValue: true,
			},
		})
		conn, err := dcpkafka.NewConnectorBuilder(cfg).
			SetSinkResponseHandler(gKafka.NewRejectionLogSinkResponseHandler()).
			SetMapper(func(e couchbase.Event) []message.KafkaMessage {
				if !e.IsMutated {
					return nil
				}
				return []message.KafkaMessage{
					{Key: []byte("ok-0"), Value: okPayload},
					{Key: []byte("ok-1"), Value: okPayload},
					{Key: []byte("huge-doc"), Value: bigPayload},
					{Key: []byte("ok-2"), Value: okPayload},
					{Key: []byte("ok-3"), Value: okPayload},
				}
			}).Build()
		if err != nil {
			t.Fatalf("Build connector: %v", err)
		}
		stop := startConnectorAsync(t, conn)

		okMsgs := consumeTopicUntil(t, env, targetTopic, 1, 45*time.Second, func(batch []kafka.Message) bool {
			return len(batch) >= 4
		})
		gotOK := make([]string, 4)
		for i := range 4 {
			gotOK[i] = string(okMsgs[i].Key)
		}
		if !slices.Equal(gotOK, []string{"ok-0", "ok-1", "ok-2", "ok-3"}) {
			t.Fatalf("unexpected valid sibling delivery: %v", gotOK)
		}

		dlqMsgs := consumeTopicUntil(t, env, dlqTopic, 1, 30*time.Second, func(batch []kafka.Message) bool {
			return len(batch) >= 1
		})
		var rl gKafka.RejectionLog
		if err := json.Unmarshal(dlqMsgs[0].Value, &rl); err != nil {
			t.Fatalf("unmarshal rejection log: %v", err)
		}
		if string(rl.Key) != "huge-doc" || rl.Topic != targetTopic || !strings.Contains(rl.Value, `"marker":"too-large"`) {
			t.Fatalf("unexpected rejection log with IncludeValue=true: key=%q topic=%q valLen=%d", rl.Key, rl.Topic, len(rl.Value))
		}
		stop()
	})
}

func TestRecordBatchV2BoundaryPayloadsAtDefaultBrokerLimit(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")

	topic := uniqueName("v2-boundary")
	// Exact Kafka default message.max.bytes (1 MiB + 12 bytes).
	createKafkaTopic(t, env, topic, 1, false, 1048588)

	agent := newCBAgent(t, env, "live-test")
	agent.upsert(t, "_default", "_default", "boundary-seed", []byte(`{"b":1}`), 0)

	// Two 524,266B messages previously summed to <= 1 MiB under v1 sizing and overflowed to 1,048,615B on wire.
	halfPayload := bytes.Repeat([]byte("a"), 524266)
	largeHeaders := make([]kafka.Header, 100)
	for i := range largeHeaders {
		largeHeaders[i] = kafka.Header{
			Key:   fmt.Sprintf("hdr-%096d", i),
			Value: bytes.Repeat([]byte("h"), 100),
		}
	}
	headerPayload := bytes.Repeat([]byte("b"), 800*1024)

	cfg := baseLiveConfig(env, "live-test", uniqueName("grp-v2-bound"), pickFreePort(t), config.Kafka{
		CollectionTopicMapping: map[string]string{"_default": topic},
		ProducerBatchSize:      100,
		ProducerBatchBytes:     "1mb",
		ProducerMaxAttempts:    1,
	})
	conn, err := dcpkafka.NewConnectorBuilder(cfg).
		SetMapper(func(e couchbase.Event) []message.KafkaMessage {
			if !e.IsMutated {
				return nil
			}
			return []message.KafkaMessage{
				{Key: []byte("half-1"), Value: halfPayload},
				{Key: []byte("half-2"), Value: halfPayload},
				{Key: []byte("hdr-heavy"), Value: headerPayload, Headers: largeHeaders},
			}
		}).Build()
	if err != nil {
		t.Fatalf("Build connector: %v", err)
	}
	stop := startConnectorAsync(t, conn)

	msgs := consumeTopicUntil(t, env, topic, 1, 45*time.Second, func(batch []kafka.Message) bool {
		return len(batch) >= 3
	})
	got := make(map[string]int, 3)
	for _, m := range msgs {
		got[string(m.Key)] = len(m.Value)
	}
	if got["half-1"] != len(halfPayload) || got["half-2"] != len(halfPayload) || got["hdr-heavy"] != len(headerPayload) {
		t.Fatalf("unexpected delivered boundary payload sizes: %+v", got)
	}
	stop()
}

func TestCompressionCodecsEventTimeAndDynamicTopicOverride(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)

	codecs := []struct {
		name string
		code int8
	}{
		{name: "gzip", code: 1},
		{name: "snappy", code: 2},
		{name: "lz4", code: 3},
		{name: "zstd", code: 4},
	}

	customTS := time.Date(2025, 3, 15, 12, 30, 45, 0, time.UTC)

	for _, codec := range codecs {
		t.Run(codec.name, func(t *testing.T) {
			cbFlushBucket(t, env, "live-test")
			primaryTopic := uniqueName("cmp-pri-" + codec.name)
			overrideTopic := uniqueName("cmp-ovr-" + codec.name)
			createKafkaTopic(t, env, primaryTopic, 1, false, 1048588)
			createKafkaTopic(t, env, overrideTopic, 1, false, 1048588)

			agent := newCBAgent(t, env, "live-test")
			agent.upsert(t, "_default", "_default", "doc-primary", []byte(`{"codec":"`+codec.name+`"}`), 0)
			agent.upsert(t, "_default", "_default", "doc-override", []byte(`{"routed":true}`), 0)

			var completionCount atomic.Int32
			cfg := baseLiveConfig(env, "live-test", uniqueName("grp-cmp-"+codec.name), pickFreePort(t), config.Kafka{
				CollectionTopicMapping:   map[string]string{"_default": primaryTopic},
				Compression:              codec.code,
				PassEventTimeToKafkaTime: true,
			})
			conn, err := dcpkafka.NewConnectorBuilder(cfg).
				SetCompletionHandler(func(msgs []kafka.Message, writeErr error) {
					if writeErr == nil {
						completionCount.Add(int32(len(msgs)))
					}
				}).
				SetMapper(func(e couchbase.Event) []message.KafkaMessage {
					if !e.IsMutated {
						return nil
					}
					if string(e.Key) == "doc-override" {
						return []message.KafkaMessage{{
							Topic:     overrideTopic,
							Key:       e.Key,
							Value:     e.Value,
							EventTime: customTS,
						}}
					}
					return []message.KafkaMessage{{Key: e.Key, Value: e.Value}}
				}).Build()
			if err != nil {
				t.Fatalf("Build %s connector: %v", codec.name, err)
			}
			stop := startConnectorAsync(t, conn)

			priMsgs := consumeTopicUntil(t, env, primaryTopic, 1, 30*time.Second, func(b []kafka.Message) bool {
				return len(b) >= 1
			})
			if string(priMsgs[0].Key) != "doc-primary" || priMsgs[0].Time.IsZero() {
				t.Fatalf("%s unexpected primary msg: key=%q time=%v", codec.name, priMsgs[0].Key, priMsgs[0].Time)
			}

			ovrMsgs := consumeTopicUntil(t, env, overrideTopic, 1, 30*time.Second, func(b []kafka.Message) bool {
				return len(b) >= 1
			})
			if string(ovrMsgs[0].Key) != "doc-override" || !ovrMsgs[0].Time.UTC().Equal(customTS) {
				t.Fatalf("%s unexpected override msg: key=%q time=%v want=%v",
					codec.name, ovrMsgs[0].Key, ovrMsgs[0].Time.UTC(), customTS)
			}
			stop()

			if completionCount.Load() < 2 {
				t.Fatalf("%s expected SetCompletionHandler invoked for >=2 msgs, got %d", codec.name, completionCount.Load())
			}
		})
	}
}

func TestFiniteModeAndCouchbaseCheckpointSyncCommitResume(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")

	topic := uniqueName("finite-cb-cp")
	createKafkaTopic(t, env, topic, 1, false, 1048588)
	groupName := uniqueName("grp-finite-cb")

	agent := newCBAgent(t, env, "live-test")
	for i := range 5 {
		agent.upsert(t, "_default", "_default", fmt.Sprintf("f1-%d", i), []byte(`{"phase":1}`), 0)
	}

	runFinite := func() {
		commitZero := time.Duration(0)
		cfg := baseLiveConfig(env, "live-test", groupName, pickFreePort(t), config.Kafka{
			CollectionTopicMapping:    map[string]string{"_default": topic},
			BatchCommitTickerDuration: &commitZero,
		})
		cfg.Dcp.Dcp.Mode = dcpConfig.DcpModeFinite
		cfg.Dcp.Metadata.ReadOnly = false

		conn, err := dcpkafka.NewConnectorBuilder(cfg).Build()
		if err != nil {
			t.Fatalf("Build finite connector: %v", err)
		}
		done := make(chan any, 1)
		go func() {
			defer func() {
				done <- recover()
			}()
			conn.Start()
		}()
		select {
		case r := <-done:
			if r != nil {
				t.Fatalf("finite connector panicked: %v", r)
			}
		case <-time.After(60 * time.Second):
			conn.Close()
			t.Fatal("finite connector did not complete within 60s")
		}
		conn.Close()
	}

	runFinite()
	for i := range 3 {
		agent.upsert(t, "_default", "_default", fmt.Sprintf("f2-%d", i), []byte(`{"phase":2}`), 0)
	}
	runFinite()

	msgs := consumeTopicUntil(t, env, topic, 1, 30*time.Second, func(b []kafka.Message) bool {
		return len(b) >= 8
	})
	p1, p2 := 0, 0
	for _, m := range msgs {
		switch {
		case strings.HasPrefix(string(m.Key), "f1-"):
			p1++
		case strings.HasPrefix(string(m.Key), "f2-"):
			p2++
		}
	}
	if p1 != 5 || p2 != 3 {
		t.Fatalf("expected 5 phase1 (no replay) and 3 phase2 docs, got p1=%d p2=%d", p1, p2)
	}
}

type inMemoryMetadata struct {
	mu        sync.Mutex
	loadCalls atomic.Int32
	saveCalls atomic.Int32
	docs      map[uint16]*models.CheckpointDocument
}

func (m *inMemoryMetadata) Save(state map[uint16]*models.CheckpointDocument, dirty map[uint16]bool, _ string) error {
	m.saveCalls.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.docs == nil {
		m.docs = make(map[uint16]*models.CheckpointDocument)
	}
	for vb, isDirty := range dirty {
		if isDirty && state[vb] != nil {
			cp := *state[vb]
			m.docs[vb] = &cp
		}
	}
	return nil
}

func (m *inMemoryMetadata) Load(
	vbIDs []uint16,
	bucketUUID string,
) (*wrapper.ConcurrentSwissMap[uint16, *models.CheckpointDocument], bool, error) {
	m.loadCalls.Add(1)
	out := wrapper.CreateConcurrentSwissMap[uint16, *models.CheckpointDocument](uint64(max(len(vbIDs), 1)))
	m.mu.Lock()
	defer m.mu.Unlock()
	exist := false
	for _, vb := range vbIDs {
		if doc, ok := m.docs[vb]; ok {
			cp := *doc
			out.Store(vb, &cp)
			exist = true
		} else {
			out.Store(vb, models.NewEmptyCheckpointDocument(bucketUUID))
		}
	}
	return out, exist, nil
}

func (m *inMemoryMetadata) Clear(vbIDs []uint16) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, vb := range vbIDs {
		delete(m.docs, vb)
	}
	return nil
}

func TestStartupTopicValidationAndCustomMetadataFunc(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")

	// Missing mapped topic fails Build() fast when allowAutoTopicCreation=false.
	missingCfg := baseLiveConfig(env, "live-test", uniqueName("grp-missing"), pickFreePort(t), config.Kafka{
		CollectionTopicMapping: map[string]string{"_default": uniqueName("does-not-exist")},
		AllowAutoTopicCreation: false,
	})
	if _, err := dcpkafka.NewConnectorBuilder(missingCfg).Build(); err == nil ||
		!strings.Contains(err.Error(), "collection topic mapping error") {
		t.Fatalf("expected missing topic error from Build(), got %v", err)
	}

	// Missing rejectionLog.topic panics in RejectionLogSinkResponseHandler.OnInit during Build().
	validTopic := uniqueName("custom-md-out")
	createKafkaTopic(t, env, validTopic, 1, false, 1048588)
	missingDLQCfg := baseLiveConfig(env, "live-test", uniqueName("grp-missing-dlq"), pickFreePort(t), config.Kafka{
		CollectionTopicMapping: map[string]string{"_default": validTopic},
		AllowAutoTopicCreation: false,
		RejectionLog:           config.RejectionLog{Topic: uniqueName("dlq-missing")},
	})
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic when rejectionLog.topic does not exist")
			}
		}()
		_, _ = dcpkafka.NewConnectorBuilder(missingDLQCfg).
			SetSinkResponseHandler(gKafka.NewRejectionLogSinkResponseHandler()).
			Build()
	}()

	// SetMetadataFunc receives a live dcpCouchbase.Client and drives Load/Save end-to-end.
	agent := newCBAgent(t, env, "live-test")
	agent.upsert(t, "_default", "_default", "cm-1", []byte(`{"ok":true}`), 0)

	store := &inMemoryMetadata{}
	var gotClient atomic.Bool
	customCfg := baseLiveConfig(env, "live-test", uniqueName("grp-custom-md"), pickFreePort(t), config.Kafka{
		CollectionTopicMapping: map[string]string{"_default": validTopic},
	})
	customCfg.Dcp.Metadata = dcpConfig.Metadata{Type: "custom-in-memory", ReadOnly: false}
	conn, err := dcpkafka.NewConnectorBuilder(customCfg).
		SetMetadataFunc(func(client dcpCouchbase.Client) dcpMetadata.Metadata {
			gotClient.Store(client != nil)
			return store
		}).Build()
	if err != nil {
		t.Fatalf("Build with SetMetadataFunc: %v", err)
	}
	stop := startConnectorAsync(t, conn)
	consumeTopicUntil(t, env, validTopic, 1, 30*time.Second, func(b []kafka.Message) bool {
		return len(b) >= 1
	})
	stop()

	if !gotClient.Load() || store.loadCalls.Load() < 1 || store.saveCalls.Load() < 1 {
		t.Fatalf("expected custom metadata func invoked with client, gotClient=%v loads=%d saves=%d",
			gotClient.Load(), store.loadCalls.Load(), store.saveCalls.Load())
	}
}

func TestRequiredAcksAllAndPartitionBalancers(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)

	for _, balancer := range []string{"Murmur2Balancer", "CRC32Balancer", "ReferenceHash"} {
		t.Run(balancer, func(t *testing.T) {
			cbFlushBucket(t, env, "live-test")
			topic := uniqueName("bal-" + strings.ToLower(balancer))
			createKafkaTopic(t, env, topic, 3, false, 1048588)

			agent := newCBAgent(t, env, "live-test")
			for i := range 6 {
				agent.upsert(t, "_default", "_default", fmt.Sprintf("item-%d", i), []byte(`{"n":1}`), 0)
			}

			cfg := baseLiveConfig(env, "live-test", uniqueName("grp-bal"), pickFreePort(t), config.Kafka{
				CollectionTopicMapping: map[string]string{"_default": topic},
				Balancer:               balancer,
				RequiredAcks:           -1,
			})
			conn, err := dcpkafka.NewConnectorBuilder(cfg).
				SetMapper(func(e couchbase.Event) []message.KafkaMessage {
					if !e.IsMutated {
						return nil
					}
					return []message.KafkaMessage{
						{Key: e.Key, Value: []byte("v1")},
						{Key: e.Key, Value: []byte("v2")},
					}
				}).Build()
			if err != nil {
				t.Fatalf("Build %s connector: %v", balancer, err)
			}
			stop := startConnectorAsync(t, conn)

			msgs := consumeTopicUntil(t, env, topic, 3, 30*time.Second, func(b []kafka.Message) bool {
				return len(b) >= 12
			})
			keyPart := make(map[string]int, 6)
			for _, m := range msgs {
				k := string(m.Key)
				if prev, exists := keyPart[k]; exists && prev != m.Partition {
					t.Fatalf("%s split key %q across partitions %d and %d", balancer, k, prev, m.Partition)
				}
				keyPart[k] = m.Partition
			}
			stop()
		})
	}
}
