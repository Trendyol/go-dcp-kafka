package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	dcpkafka "github.com/Trendyol/go-dcp-kafka"
	"github.com/Trendyol/go-dcp-kafka/config"
	"github.com/Trendyol/go-dcp-kafka/couchbase"
	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"
)

func TestLiveMutationDeletionExpirationAndMultiScope(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")

	defaultTopic := uniqueName("live-default")
	ordersTopic := uniqueName("live-orders")
	createKafkaTopic(t, env, defaultTopic, 1, false, 1048588)
	createKafkaTopic(t, env, ordersTopic, 1, false, 1048588)

	port := pickFreePort(t)
	cfg := baseLiveConfig(env, "live-test", uniqueName("grp-live"), port, config.Kafka{
		CollectionTopicMapping: map[string]string{
			"_default":    defaultTopic,
			"shop.orders": ordersTopic,
		},
	})
	cfg.Dcp.ScopeName = ""
	cfg.Dcp.Scopes = []dcpConfig.ScopeFilter{
		{Name: "_default", Collections: []string{"_default"}},
		{Name: "shop", Collections: []string{"orders"}},
	}

	conn, err := dcpkafka.NewConnectorBuilder(cfg).
		SetMapper(func(e couchbase.Event) []message.KafkaMessage {
			kind := "mutate"
			if e.IsDeleted {
				kind = "delete"
			} else if e.IsExpired {
				kind = "expire"
			}
			return []message.KafkaMessage{{
				Key:   e.Key,
				Value: e.Value,
				Headers: []kafka.Header{
					{Key: "kind", Value: []byte(kind)},
					{Key: "scope", Value: []byte(e.ScopeName)},
				},
			}}
		}).Build()
	if err != nil {
		t.Fatalf("Build connector: %v", err)
	}
	stop := startConnectorAsync(t, conn)
	waitFor(t, 20*time.Second, "live connector API ready", func() bool {
		_, mErr := fetchMetrics(port)
		return mErr == nil
	})

	agent := newCBAgent(t, env, "live-test")
	agent.upsert(t, "_default", "_default", "doc-del", []byte(`{"v":1}`), 0)
	agent.remove(t, "_default", "_default", "doc-del")
	agent.upsert(t, "_default", "_default", "doc-exp", []byte(`{"ttl":true}`), 2)
	agent.upsert(t, "shop", "orders", "ord-1", []byte(`{"amount":99}`), 0)

	go func() {
		time.Sleep(3 * time.Second)
		for range 5 {
			agent.touchLazyExpiry("_default", "_default", "doc-exp")
			time.Sleep(500 * time.Millisecond)
		}
	}()

	headerVal := func(m kafka.Message, key string) string {
		for _, h := range m.Headers {
			if h.Key == key {
				return string(h.Value)
			}
		}
		return ""
	}

	consumeTopicUntil(t, env, defaultTopic, 1, 45*time.Second, func(msgs []kafka.Message) bool {
		var gotDel, gotExp bool
		for _, m := range msgs {
			if string(m.Key) == "doc-del" && headerVal(m, "kind") == "delete" {
				gotDel = true
			}
			if string(m.Key) == "doc-exp" && headerVal(m, "kind") == "expire" {
				gotExp = true
			}
		}
		return gotDel && gotExp
	})

	orderMsgs := consumeTopicUntil(t, env, ordersTopic, 1, 30*time.Second, func(msgs []kafka.Message) bool {
		return len(msgs) >= 1
	})
	if string(orderMsgs[0].Key) != "ord-1" || headerVal(orderMsgs[0], "scope") != "shop" {
		t.Fatalf("unexpected shop.orders message: key=%q scope=%q", orderMsgs[0].Key, headerVal(orderMsgs[0], "scope"))
	}

	stop()
}

func TestBatchBytesChunkingFanOutAndPipelining(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")

	topic := uniqueName("fanout-pipe")
	createKafkaTopic(t, env, topic, 2, false, 1048588)

	agent := newCBAgent(t, env, "live-test")
	const docCount = 20
	payload := []byte(strings.Repeat("x", 400))
	for i := range docCount {
		agent.upsert(t, "_default", "_default", fmt.Sprintf("k-%02d", i), payload, 0)
	}

	port := pickFreePort(t)
	cfg := baseLiveConfig(env, "live-test", uniqueName("grp-pipe"), port, config.Kafka{
		CollectionTopicMapping: map[string]string{"_default": topic},
		ProducerBatchSize:      100,
		ProducerBatchBytes:     1024, // smaller than 3x400 fan-out -> exercises byte-limit chunking (PR #104)
		ConcurrentRequest:      4,
	})

	conn, err := dcpkafka.NewConnectorBuilder(cfg).
		SetMapper(func(e couchbase.Event) []message.KafkaMessage {
			if !e.IsMutated {
				return nil
			}
			out := make([]message.KafkaMessage, 3)
			for i := range 3 {
				out[i] = message.KafkaMessage{
					Key:   e.Key,
					Value: []byte(fmt.Sprintf("%d:%s", i, string(e.Value))),
				}
			}
			return out
		}).Build()
	if err != nil {
		t.Fatalf("Build connector: %v", err)
	}
	stop := startConnectorAsync(t, conn)

	msgs := consumeTopicUntil(t, env, topic, 2, 45*time.Second, func(batch []kafka.Message) bool {
		return len(batch) >= docCount*3
	})

	// Verify per-key ordering (0:, 1:, 2:) preserved despite concurrentRequest=4.
	perKey := make(map[string][]byte, docCount)
	for _, m := range msgs {
		k := string(m.Key)
		if len(perKey[k]) < 3 {
			perKey[k] = append(perKey[k], m.Value[0])
		}
	}
	for k, seq := range perKey {
		if string(seq) != "012" {
			t.Fatalf("per-key ordering broken for %s: got %q", k, string(seq))
		}
	}

	stop()
}

func TestBatchMapperAndYAMLConfigEnvExpansion(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")

	topic := uniqueName("batch-mapper")
	createKafkaTopic(t, env, topic, 1, false, 1048588)

	agent := newCBAgent(t, env, "live-test")
	for i := range 5 {
		agent.upsert(t, "_default", "_default", fmt.Sprintf("bm-%d", i), []byte(`{"ok":true}`), 0)
	}

	port := pickFreePort(t)
	t.Setenv("ITEST_CB_PASS", env.cbPass)
	t.Setenv("ITEST_TOPIC", topic)
	t.Setenv("ITEST_PORT", fmt.Sprintf("%d", port))
	t.Setenv("ITEST_CLIENT_ID", "safe-client-id")

	yamlPath := filepath.Join(t.TempDir(), "config.yml")
	yamlContent := fmt.Sprintf(`
hosts:
  - %s
username: %s
password: "${ITEST_CB_PASS}"
bucketName: live-test
rollbackMitigation:
  disabled: true
checkpoint:
  type: auto
api:
  port: ${ITEST_PORT}
dcp:
  group:
    name: %s
    membership:
      type: static
metadata:
  type: couchbase
  readOnly: true
  config:
    bucket: checkpoint-bucket-name
    scope: _default
    collection: _default
kafka:
  clientID: ${ITEST_CLIENT_ID}
  collectionTopicMapping:
    _default: ${ITEST_TOPIC}
  brokers:
    - %s
  producerBatchTickerDuration: 100ms
`, env.cbHost, env.cbUser, uniqueName("grp-bm"), env.kafkaBrokers[0])
	if err := os.WriteFile(yamlPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatal(err)
	}

	customMetric := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "go_dcp_kafka_itest_custom_collector_total",
		Help: "custom collector metric",
	})
	customMetric.Inc()

	customLog := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	conn, err := dcpkafka.NewConnectorBuilder(yamlPath).
		SetLogger(customLog).
		SetMetricCollectors(customMetric).
		SetBatchMapper(func(batch *models.Batch) [][]message.KafkaMessage {
			out := make([][]message.KafkaMessage, len(batch.Items))
			for i := range batch.Items {
				if batch.Items[i].Kind == models.BatchEventMutation {
					out[i] = []message.KafkaMessage{{
						Key:   batch.Items[i].Key,
						Value: batch.Items[i].Value,
					}}
				}
			}
			return out
		}).Build()
	if err != nil {
		t.Fatalf("Build from YAML: %v", err)
	}
	stop := startConnectorAsync(t, conn)

	consumeTopicUntil(t, env, topic, 1, 30*time.Second, func(msgs []kafka.Message) bool {
		return len(msgs) >= 5
	})

	body, err := fetchMetrics(port)
	if err != nil || !strings.Contains(body, "go_dcp_kafka_itest_custom_collector_total") {
		t.Fatalf("expected custom collector on /metrics, err=%v", err)
	}
	stop()
}

func TestKafkaAndConnectMetadataCheckpointResume(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)

	for _, mdType := range []string{dcpkafka.MetadataTypeKafka, dcpkafka.MetadataTypeConnect} {
		t.Run(mdType, func(t *testing.T) {
			cbFlushBucket(t, env, "live-test")
			outTopic := uniqueName("md-out-" + mdType)
			cpTopic := uniqueName("md-cp-" + mdType)
			createKafkaTopic(t, env, outTopic, 1, false, 1048588)

			mdCfg := map[string]string{"topic": cpTopic}
			if mdType == dcpkafka.MetadataTypeKafka {
				// Auto-creates compacted topic with replicationFactor=1 (verifies min.insync.replicas=1 clamp).
				mdCfg["partition"] = "2"
				mdCfg["replicationFactor"] = "1"
			} else {
				createKafkaTopic(t, env, cpTopic, 2, true, 1048588)
				// Seed an unrelated connector's record to verify vbID=0 is NOT overwritten.
				w := &kafka.Writer{Addr: kafka.TCP(env.kafkaBrokers...), Topic: cpTopic}
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				err := w.WriteMessages(ctx, kafka.Message{
					Key:   []byte(`["other-connector",{"bucket":"live-test","partition":"0"}]`),
					Value: []byte(`{"vbuuid":1,"collectionsManifestUid":1,"bySeqno":9999,"snapshotStartSeqno":9999,"snapshotEndSeqno":9999}`),
				})
				cancel()
				_ = w.Close()
				if err != nil {
					t.Fatalf("seed unrelated connect offset: %v", err)
				}
			}

			groupName := uniqueName("grp-md-" + mdType)
			agent := newCBAgent(t, env, "live-test")
			for i := range 5 {
				agent.upsert(t, "_default", "_default", fmt.Sprintf("phase1-%d", i), []byte(`{"p":1}`), 0)
			}

			runPhase := func(expectedKeyPrefix string, wantCount int) {
				cfg := baseLiveConfig(env, "live-test", groupName, pickFreePort(t), config.Kafka{
					CollectionTopicMapping: map[string]string{"_default": outTopic},
				})
				cfg.Dcp.Metadata = dcpConfig.Metadata{
					Type:     mdType,
					ReadOnly: false,
					Config:   mdCfg,
				}
				conn, err := dcpkafka.NewConnectorBuilder(cfg).Build()
				if err != nil {
					t.Fatalf("Build %s connector: %v", mdType, err)
				}
				stop := startConnectorAsync(t, conn)
				consumeTopicUntil(t, env, outTopic, 1, 45*time.Second, func(msgs []kafka.Message) bool {
					n := 0
					for _, m := range msgs {
						if strings.HasPrefix(string(m.Key), expectedKeyPrefix) {
							n++
						}
					}
					return n >= wantCount
				})
				stop()
			}

			runPhase("phase1-", 5)

			// Write phase2 docs while connector is stopped, then restart with same groupName.
			for i := range 3 {
				agent.upsert(t, "_default", "_default", fmt.Sprintf("phase2-%d", i), []byte(`{"p":2}`), 0)
			}
			runPhase("phase2-", 3)

			// Ensure phase1 keys were NOT replayed after checkpoint resume.
			all := consumeTopicUntil(t, env, outTopic, 1, 15*time.Second, func(msgs []kafka.Message) bool {
				return len(msgs) >= 8
			})
			phase1Count := 0
			for _, m := range all {
				if strings.HasPrefix(string(m.Key), "phase1-") {
					phase1Count++
				}
			}
			if phase1Count != 5 {
				t.Fatalf("%s metadata replayed phase1 docs: expected 5, got %d", mdType, phase1Count)
			}
		})
	}
}

func TestRejectionLogSinkResponseHandler(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")

	targetTopic := uniqueName("rej-target")
	dlqTopic := uniqueName("rej-dlq")
	createKafkaTopic(t, env, targetTopic, 1, false, 4096) // tight max.message.bytes to trigger broker rejection
	createKafkaTopic(t, env, dlqTopic, 1, false, 1048588)

	agent := newCBAgent(t, env, "live-test")
	agent.upsert(t, "_default", "_default", "too-big", []byte(`{"pad":"`+strings.Repeat("a", 8192)+`"}`), 0)
	agent.upsert(t, "_default", "_default", "small-ok", []byte(`{"ok":1}`), 0)

	cfg := baseLiveConfig(env, "live-test", uniqueName("grp-rej"), pickFreePort(t), config.Kafka{
		CollectionTopicMapping: map[string]string{"_default": targetTopic},
		ProducerBatchSize:      1,
		ProducerMaxAttempts:    1,
		RejectionLog: config.RejectionLog{
			Topic:        dlqTopic,
			IncludeValue: false,
		},
	})
	conn, err := dcpkafka.NewConnectorBuilder(cfg).
		SetSinkResponseHandler(gKafka.NewRejectionLogSinkResponseHandler()).
		Build()
	if err != nil {
		t.Fatalf("Build rejection connector: %v", err)
	}
	stop := startConnectorAsync(t, conn)

	dlqMsgs := consumeTopicUntil(t, env, dlqTopic, 1, 45*time.Second, func(msgs []kafka.Message) bool {
		return len(msgs) >= 1
	})
	var rl gKafka.RejectionLog
	if err := json.Unmarshal(dlqMsgs[0].Value, &rl); err != nil {
		t.Fatalf("unmarshal rejection log: %v", err)
	}
	if string(rl.Key) != "too-big" || rl.Topic != targetTopic || rl.Error == "" || rl.Value != "" {
		t.Fatalf("unexpected rejection log payload: %+v", rl)
	}

	okMsgs := consumeTopicUntil(t, env, targetTopic, 1, 30*time.Second, func(msgs []kafka.Message) bool {
		return len(msgs) >= 1
	})
	if string(okMsgs[0].Key) != "small-ok" {
		t.Fatalf("expected small-ok delivered, got %q", okMsgs[0].Key)
	}
	stop()
}

func TestTwoPodCouchbaseMembershipRebalance(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")

	topic := uniqueName("rebalance")
	createKafkaTopic(t, env, topic, 1, false, 1048588)
	groupName := uniqueName("grp-rebal")

	newPod := func() (dcpkafka.Connector, int) {
		port := pickFreePort(t)
		cfg := baseLiveConfig(env, "live-test", groupName, port, config.Kafka{
			CollectionTopicMapping: map[string]string{"_default": topic},
		})
		cfg.Dcp.Dcp.Group.Membership = dcpConfig.DCPGroupMembership{
			Type:           "couchbase",
			RebalanceDelay: 500 * time.Millisecond,
			Config: map[string]string{
				"bucket":              "checkpoint-bucket-name",
				"scope":               "_default",
				"collection":          "_default",
				"heartbeatInterval":   "1s",
				"heartbeatTolerance":  "3s",
				"monitorInterval":     "1s",
				"rebalanceGraceDelay": "500ms",
			},
		}
		cfg.Dcp.Metadata.ReadOnly = false
		conn, err := dcpkafka.NewConnectorBuilder(cfg).Build()
		if err != nil {
			t.Fatalf("Build rebalance pod: %v", err)
		}
		return conn, port
	}

	pod1, port1 := newPod()
	pod2, port2 := newPod()
	stop1 := startConnectorAsync(t, pod1)
	stop2 := startConnectorAsync(t, pod2)

	var totalVBs int
	waitFor(t, 45*time.Second, "two pods split all vBuckets", func() bool {
		b1, e1 := fetchMetrics(port1)
		b2, e2 := fetchMetrics(port2)
		if e1 != nil || e2 != nil {
			return false
		}
		vbTotal, okT := parseMetricGauge(b1, "cbgo_vbucket_count_current")
		v1, ok1 := parseMetricGauge(b1, "cbgo_active_stream_current")
		v2, ok2 := parseMetricGauge(b2, "cbgo_active_stream_current")
		if !okT || vbTotal <= 0 || !ok1 || !ok2 {
			return false
		}
		totalVBs = int(vbTotal)
		return v1 > 0 && v2 > 0 && int(v1+v2) == totalVBs
	})

	// Stop pod2 and verify pod1 reclaims all vBuckets cleanly.
	stop2()
	waitFor(t, 45*time.Second, "pod1 reclaims all vBuckets", func() bool {
		b1, e1 := fetchMetrics(port1)
		if e1 != nil {
			return false
		}
		v1, ok1 := parseMetricGauge(b1, "cbgo_active_stream_current")
		return ok1 && int(v1) == totalVBs
	})

	agent := newCBAgent(t, env, "live-test")
	agent.upsert(t, "_default", "_default", "after-rebalance", []byte(`{"ok":true}`), 0)
	consumeTopicUntil(t, env, topic, 1, 30*time.Second, func(msgs []kafka.Message) bool {
		for _, m := range msgs {
			if string(m.Key) == "after-rebalance" {
				return true
			}
		}
		return false
	})
	stop1()
}

func TestBoundedShutdownWhenKafkaUnreachable(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")

	agent := newCBAgent(t, env, "live-test")
	agent.upsert(t, "_default", "_default", "stuck-doc", []byte(`{"x":1}`), 0)

	// Blackhole TCP listener accepts connections and holds them silently so
	// WriteMessages stays blocked in flight until the connector's 15s drain timer cancels it.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen blackhole: %v", err)
	}
	stopBlackhole := make(chan struct{})
	var bhMu sync.Mutex
	var bhConns []net.Conn
	connAccepted := make(chan struct{}, 1)
	go func() {
		for {
			c, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			bhMu.Lock()
			bhConns = append(bhConns, c)
			bhMu.Unlock()
			select {
			case connAccepted <- struct{}{}:
			default:
			}
			go func(nc net.Conn) {
				<-stopBlackhole
				_ = nc.Close()
			}(c)
		}
	}()
	t.Cleanup(func() {
		close(stopBlackhole)
		_ = ln.Close()
		bhMu.Lock()
		for _, c := range bhConns {
			_ = c.Close()
		}
		bhMu.Unlock()
	})

	cfg := baseLiveConfig(env, "live-test", uniqueName("grp-down"), pickFreePort(t), config.Kafka{
		Brokers:                []string{ln.Addr().String()},
		CollectionTopicMapping: map[string]string{"_default": "unreachable-topic"},
		AllowAutoTopicCreation: true,
		ProducerMaxAttempts:    math.MaxInt,
		ReadTimeout:            60 * time.Second,
		WriteTimeout:           60 * time.Second,
	})

	conn, err := dcpkafka.NewConnectorBuilder(cfg).Build()
	if err != nil {
		t.Fatalf("Build connector: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn.Start()
	}()

	select {
	case <-connAccepted:
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for connector to dial blackhole Kafka listener")
	}
	startClose := time.Now()
	conn.Close()
	wg.Wait()

	if elapsed := time.Since(startClose); elapsed > 25*time.Second {
		t.Fatalf("shutdown hung longer than bounded drain window: %v", elapsed)
	}
}
