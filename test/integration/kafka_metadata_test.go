package integration

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	dcpkafka "github.com/Trendyol/go-dcp-kafka"
	"github.com/Trendyol/go-dcp-kafka/config"
	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	kMetadata "github.com/Trendyol/go-dcp-kafka/kafka/metadata"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"github.com/segmentio/kafka-go"
)

func describeTopicConfig(t *testing.T, env testEnv, topic string, keys ...string) map[string]string {
	t.Helper()
	kc := &kafka.Client{Addr: kafka.TCP(env.kafkaBrokers...), Timeout: 10 * time.Second}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := kc.DescribeConfigs(ctx, &kafka.DescribeConfigsRequest{
		Addr: kc.Addr,
		Resources: []kafka.DescribeConfigRequestResource{{
			ResourceType: kafka.ResourceTypeTopic,
			ResourceName: topic,
			ConfigNames:  keys,
		}},
	})
	if err != nil {
		t.Fatalf("DescribeConfigs(%s): %v", topic, err)
	}
	out := make(map[string]string, len(keys))
	for _, res := range resp.Resources {
		if res.Error != nil {
			t.Fatalf("DescribeConfigs(%s) resource error: %v", topic, res.Error)
		}
		for _, entry := range res.ConfigEntries {
			out[entry.ConfigName] = entry.ConfigValue
		}
	}
	return out
}

func totalTopicEndOffset(t *testing.T, env testEnv, topic string) int64 {
	t.Helper()
	cl, err := gKafka.NewClientWithError(&config.Connector{
		Kafka: config.Kafka{Brokers: env.kafkaBrokers, ReadTimeout: 10 * time.Second},
	})
	if err != nil {
		t.Fatalf("NewClientWithError: %v", err)
	}
	if closer, ok := cl.(io.Closer); ok {
		defer func() { _ = closer.Close() }()
	}
	parts, err := cl.GetPartitions(topic)
	if err != nil {
		t.Fatalf("GetPartitions(%s): %v", topic, err)
	}
	offsets, err := cl.GetEndOffsets(topic, parts)
	if err != nil {
		t.Fatalf("GetEndOffsets(%s): %v", topic, err)
	}
	var sum int64
	for _, po := range offsets {
		if po.LastOffset > 0 {
			sum += po.LastOffset
		}
	}
	return sum
}

func TestKafkaMetadataAutoCreateCompactedAndPolicyValidation(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)

	outTopic := uniqueName("kmd-policy-out")
	createKafkaTopic(t, env, outTopic, 1, false, 1048588)

	// 1. Auto-created topic uses cleanup.policy=compact and clamps min.insync.replicas=1 for rf=1.
	autoTopic := uniqueName("kmd-auto")
	cfg := baseLiveConfig(env, "live-test", uniqueName("grp-auto"), pickFreePort(t), config.Kafka{
		CollectionTopicMapping: map[string]string{"_default": outTopic},
	})
	cfg.Dcp.Metadata = dcpConfig.Metadata{
		Type: dcpkafka.MetadataTypeKafka,
		Config: map[string]string{
			"topic":             autoTopic,
			"partition":         "4",
			"replicationFactor": "1",
		},
	}
	conn, err := dcpkafka.NewConnectorBuilder(cfg).Build()
	if err != nil {
		t.Fatalf("Build with auto-created kafka metadata topic: %v", err)
	}
	conn.Close()

	topicCfg := describeTopicConfig(t, env, autoTopic, "cleanup.policy", "min.insync.replicas")
	if topicCfg["cleanup.policy"] != "compact" {
		t.Fatalf("expected cleanup.policy=compact, got %q", topicCfg["cleanup.policy"])
	}
	if topicCfg["min.insync.replicas"] != "1" {
		t.Fatalf("expected min.insync.replicas=1 for rf=1, got %q", topicCfg["min.insync.replicas"])
	}

	// 2. Existing non-compacted topic (cleanup.policy=delete) must be rejected cleanly.
	deleteTopic := uniqueName("kmd-delete-only")
	createKafkaTopic(t, env, deleteTopic, 2, false, 1048588)
	cfgBad := baseLiveConfig(env, "live-test", uniqueName("grp-del"), pickFreePort(t), config.Kafka{
		CollectionTopicMapping: map[string]string{"_default": outTopic},
	})
	cfgBad.Dcp.Metadata = dcpConfig.Metadata{
		Type: dcpkafka.MetadataTypeKafka,
		Config: map[string]string{
			"topic":             deleteTopic,
			"partition":         "2",
			"replicationFactor": "1",
		},
	}
	if badConn, bErr := dcpkafka.NewConnectorBuilder(cfgBad).Build(); bErr == nil {
		badConn.Close()
		t.Fatal("expected Build to fail for non-compacted kafka metadata topic")
	}

	// 3. Existing topic with cleanup.policy=compact,delete is accepted.
	mixedTopic := uniqueName("kmd-mixed")
	kc := &kafka.Client{Addr: kafka.TCP(env.kafkaBrokers...), Timeout: 10 * time.Second}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := kc.CreateTopics(ctx, &kafka.CreateTopicsRequest{
		Addr: kc.Addr,
		Topics: []kafka.TopicConfig{{
			Topic:             mixedTopic,
			NumPartitions:     1,
			ReplicationFactor: 1,
			ConfigEntries: []kafka.ConfigEntry{
				{ConfigName: "cleanup.policy", ConfigValue: "compact,delete"},
				{ConfigName: "min.insync.replicas", ConfigValue: "1"},
			},
		}},
	})
	if err != nil || resp.Errors[mixedTopic] != nil {
		t.Fatalf("create compact,delete topic: err=%v topicErr=%v", err, resp.Errors[mixedTopic])
	}
	waitFor(t, 15*time.Second, "mixed topic metadata ready", func() bool {
		return describeTopicConfig(t, env, mixedTopic, "cleanup.policy")["cleanup.policy"] == "compact,delete"
	})

	cfgMixed := baseLiveConfig(env, "live-test", uniqueName("grp-mix"), pickFreePort(t), config.Kafka{
		CollectionTopicMapping: map[string]string{"_default": outTopic},
	})
	cfgMixed.Dcp.Metadata = dcpConfig.Metadata{
		Type: dcpkafka.MetadataTypeKafka,
		Config: map[string]string{
			"topic":             mixedTopic,
			"partition":         "1",
			"replicationFactor": "1",
		},
	}
	mixedConn, err := dcpkafka.NewConnectorBuilder(cfgMixed).Build()
	if err != nil {
		t.Fatalf("expected compact,delete metadata topic accepted, got: %v", err)
	}
	mixedConn.Close()
}

func TestKafkaMetadataMultiGroupIsolationAndColonGroupName(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")

	sharedCPTopic := uniqueName("kmd-shared-cp")
	outA := uniqueName("kmd-out-a")
	outB := uniqueName("kmd-out-b")
	createKafkaTopic(t, env, outA, 1, false, 1048588)
	createKafkaTopic(t, env, outB, 1, false, 1048588)

	groupA := uniqueName("simple-alpha")
	groupB := uniqueName("team:svc:beta") // contains colons

	agent := newCBAgent(t, env, "live-test")
	for i := range 6 {
		agent.upsert(t, "_default", "_default", fmt.Sprintf("p1-%d", i), []byte(`{"p":1}`), 0)
	}

	runGroup := func(groupName, outTopic, prefix string, want int) {
		cfg := baseLiveConfig(env, "live-test", groupName, pickFreePort(t), config.Kafka{
			CollectionTopicMapping: map[string]string{"_default": outTopic},
		})
		cfg.Dcp.Metadata = dcpConfig.Metadata{
			Type: dcpkafka.MetadataTypeKafka,
			Config: map[string]string{
				"topic":             sharedCPTopic,
				"partition":         "3",
				"replicationFactor": "1",
			},
		}
		conn, err := dcpkafka.NewConnectorBuilder(cfg).Build()
		if err != nil {
			t.Fatalf("Build(%s): %v", groupName, err)
		}
		stop := startConnectorAsync(t, conn)
		consumeTopicUntil(t, env, outTopic, 1, 45*time.Second, func(msgs []kafka.Message) bool {
			n := 0
			for _, m := range msgs {
				if strings.HasPrefix(string(m.Key), prefix) {
					n++
				}
			}
			return n >= want
		})
		stop()
	}

	// Group A checkpoints phase 1 on the shared topic.
	runGroup(groupA, outA, "p1-", 6)

	// Group B (with colons in its name) shares the exact same topic and must still see all 6 phase-1 docs.
	runGroup(groupB, outB, "p1-", 6)

	// Write phase 2 docs; restarting both groups must deliver only phase 2 without replaying phase 1.
	for i := range 4 {
		agent.upsert(t, "_default", "_default", fmt.Sprintf("p2-%d", i), []byte(`{"p":2}`), 0)
	}
	runGroup(groupA, outA, "p2-", 4)
	runGroup(groupB, outB, "p2-", 4)

	for name, outTopic := range map[string]string{groupA: outA, groupB: outB} {
		msgs := consumeTopicUntil(t, env, outTopic, 1, 15*time.Second, func(batch []kafka.Message) bool {
			return len(batch) >= 10
		})
		p1 := 0
		for _, m := range msgs {
			if strings.HasPrefix(string(m.Key), "p1-") {
				p1++
			}
		}
		if p1 != 6 {
			t.Fatalf("group %s replayed phase-1 docs: expected 6, got %d (total=%d)", name, p1, len(msgs))
		}
	}
}

func TestKafkaMetadataRoundRobinKeyAffinityReadOnlyAndClear(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")

	cpTopic := uniqueName("kmd-rr-cp")
	outTopic := uniqueName("kmd-rr-out")
	createKafkaTopic(t, env, outTopic, 2, false, 1048588)
	groupName := uniqueName("grp-rr")

	agent := newCBAgent(t, env, "live-test")
	for i := range 8 {
		agent.upsert(t, "_default", "_default", fmt.Sprintf("init-%d", i), []byte(`{"v":1}`), 0)
	}

	// Produce with RoundRobin balancer; metadata writer must still enforce key-affine partitioning.
	makeCfg := func(readOnly bool) *config.Connector {
		cfg := baseLiveConfig(env, "live-test", groupName, pickFreePort(t), config.Kafka{
			CollectionTopicMapping: map[string]string{"_default": outTopic},
			Balancer:               "RoundRobin",
			ProducerBatchSize:      1,
		})
		cfg.Dcp.Checkpoint.Type = "manual"
		cfg.Dcp.Metadata = dcpConfig.Metadata{
			Type:     dcpkafka.MetadataTypeKafka,
			ReadOnly: readOnly,
			Config: map[string]string{
				"topic":             cpTopic,
				"partition":         "4",
				"replicationFactor": "1",
			},
		}
		return cfg
	}

	conn1, err := dcpkafka.NewConnectorBuilder(makeCfg(false)).Build()
	if err != nil {
		t.Fatalf("Build conn1: %v", err)
	}
	stop1 := startConnectorAsync(t, conn1)
	consumeTopicUntil(t, env, outTopic, 2, 45*time.Second, func(msgs []kafka.Message) bool {
		return len(msgs) >= 8
	})
	// Update same keys so multiple checkpoint saves hit the same vBucket keys.
	for i := range 8 {
		agent.upsert(t, "_default", "_default", fmt.Sprintf("init-%d", i), []byte(`{"v":2}`), 0)
	}
	consumeTopicUntil(t, env, outTopic, 2, 45*time.Second, func(msgs []kafka.Message) bool {
		return len(msgs) >= 16
	})
	stop1()

	// Verify every checkpoint key always routed to one single partition (never scattered by RoundRobin).
	cpTotal := totalTopicEndOffset(t, env, cpTopic)
	if cpTotal == 0 {
		t.Fatal("expected checkpoint records written to kafka metadata topic")
	}
	cpMsgs := consumeTopicUntil(t, env, cpTopic, 4, 20*time.Second, func(msgs []kafka.Message) bool {
		return int64(len(msgs)) >= cpTotal
	})
	keyPart := make(map[string]int)
	for _, m := range cpMsgs {
		k := string(m.Key)
		if prev, ok := keyPart[k]; ok && prev != m.Partition {
			t.Fatalf("checkpoint key %q scattered across partitions %d and %d under RoundRobin", k, prev, m.Partition)
		}
		keyPart[k] = m.Partition
	}

	// Verify metadata.readOnly=true loads checkpoints (no replay of init-*) without writing new offsets.
	for i := range 3 {
		agent.upsert(t, "_default", "_default", fmt.Sprintf("ro-%d", i), []byte(`{"ro":true}`), 0)
	}
	connRO, err := dcpkafka.NewConnectorBuilder(makeCfg(true)).Build()
	if err != nil {
		t.Fatalf("Build connRO: %v", err)
	}
	stopRO := startConnectorAsync(t, connRO)
	consumeTopicUntil(t, env, outTopic, 2, 45*time.Second, func(msgs []kafka.Message) bool {
		n := 0
		for _, m := range msgs {
			if strings.HasPrefix(string(m.Key), "ro-") {
				n++
			}
		}
		return n >= 3
	})
	stopRO()
	if afterRO := totalTopicEndOffset(t, env, cpTopic); afterRO != cpTotal {
		t.Fatalf("readOnly=true wrote to checkpoint topic: before=%d after=%d", cpTotal, afterRO)
	}

	// Verify Clear writes tombstones so Load returns exist=false and restarting replays from zero.
	clCfg := &config.Connector{
		Kafka: config.Kafka{Brokers: env.kafkaBrokers, Balancer: "RoundRobin", ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second},
	}
	clCfg.ApplyDefaults()
	cl, err := gKafka.NewClientWithError(clCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.(io.Closer).Close() }()
	md, err := kMetadata.NewKafkaMetadataWithError(cl, map[string]string{
		"topic": cpTopic, "partition": "4", "replicationFactor": "1",
	}, groupName)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = md.(io.Closer).Close() }()

	allVBs := make([]uint16, 128)
	for i := range allVBs {
		allVBs[i] = uint16(i)
	}
	if err := md.Clear(allVBs); err != nil {
		t.Fatalf("Clear checkpoints: %v", err)
	}
	state, exist, err := md.Load(allVBs, "test-uuid")
	if err != nil {
		t.Fatalf("Load after Clear: %v", err)
	}
	if exist {
		t.Fatal("expected exist=false after Clear wrote tombstones")
	}
	for _, vb := range allVBs {
		doc, ok := state.Load(vb)
		if !ok || doc.Checkpoint.SeqNo != 0 {
			t.Fatalf("expected vb %d reset to seqNo 0 after Clear, got %+v", vb, doc)
		}
	}
}

func TestKafkaMetadataRequestedVBucketsAndCorruptedMarker(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)

	cpTopic := uniqueName("kmd-corrupt")
	groupName := uniqueName("grp-corrupt")
	clCfg := &config.Connector{
		Kafka: config.Kafka{Brokers: env.kafkaBrokers, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second},
	}
	clCfg.ApplyDefaults()
	cl, err := gKafka.NewClientWithError(clCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.(io.Closer).Close() }()

	md, err := kMetadata.NewKafkaMetadataWithError(cl, map[string]string{
		"topic": cpTopic, "partition": "2", "replicationFactor": "1",
	}, groupName)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = md.(io.Closer).Close() }()

	mkDoc := func(seq uint64) *models.CheckpointDocument {
		return &models.CheckpointDocument{
			Checkpoint: &models.CheckpointDocumentCheckpoint{
				VbUUID:   1234,
				SeqNo:    seq,
				Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: seq, EndSeqNo: seq + 5},
			},
			BucketUUID: "bucket-uuid",
		}
	}
	if err := md.Save(
		map[uint16]*models.CheckpointDocument{1: mkDoc(11), 5: mkDoc(55)},
		map[uint16]bool{1: true, 5: true},
		"bucket-uuid",
	); err != nil {
		t.Fatalf("Save: %v", err)
	}

	// Inject a corrupted JSON checkpoint directly for vbID 2.
	w := cl.Producer(nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	err = w.WriteMessages(ctx, kafka.Message{
		Topic: cpTopic,
		Key:   []byte(fmt.Sprintf("_connector:cbgo:%s:checkpoint:2", groupName)),
		Value: []byte(`{corrupted-json`),
	})
	cancel()
	_ = w.Close()
	if err != nil {
		t.Fatalf("inject corrupted checkpoint: %v", err)
	}

	// Request only vb 1 & 2: vb 5 must NOT leak into returned state, vb 2 must have Corrupted=true.
	st, exist, err := md.Load([]uint16{1, 2}, "bucket-uuid")
	if err != nil {
		t.Fatalf("Load([1,2]): %v", err)
	}
	if !exist {
		t.Fatal("expected exist=true because vb 1 is valid")
	}
	if _, leaked := st.Load(5); leaked {
		t.Fatal("unrequested vb 5 leaked into state")
	}
	if d1, _ := st.Load(1); d1.Checkpoint.SeqNo != 11 || d1.Corrupted {
		t.Fatalf("unexpected vb 1 doc: %+v", d1)
	}
	if d2, _ := st.Load(2); !d2.Corrupted || d2.Checkpoint.SeqNo != 0 {
		t.Fatalf("expected vb 2 marked Corrupted=true with SeqNo=0, got %+v", d2)
	}

	// Request only vb 2 (corrupted) -> exist must be false.
	st2, exist2, err := md.Load([]uint16{2}, "bucket-uuid")
	if err != nil || exist2 {
		t.Fatalf("expected exist=false for corrupted-only request, got exist=%v err=%v", exist2, err)
	}
	if d2, _ := st2.Load(2); !d2.Corrupted {
		t.Fatalf("expected vb 2 Corrupted=true")
	}

	// Request only missing vb 99 -> exist must be false (unrequested vb 1/5 do not set exist).
	_, exist99, err := md.Load([]uint16{99}, "bucket-uuid")
	if err != nil || exist99 {
		t.Fatalf("expected exist=false for missing vb 99, got exist=%v err=%v", exist99, err)
	}
}

func TestKafkaMetadataWithCouchbaseMembershipRebalance(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")

	outTopic := uniqueName("kmd-rebal-out")
	cpTopic := uniqueName("kmd-rebal-cp")
	createKafkaTopic(t, env, outTopic, 2, false, 1048588)
	createKafkaTopic(t, env, cpTopic, 4, true, 1048588)
	groupName := uniqueName("grp-kmd-rebal")

	newPod := func() (dcpkafka.Connector, int) {
		port := pickFreePort(t)
		cfg := baseLiveConfig(env, "live-test", groupName, port, config.Kafka{
			CollectionTopicMapping: map[string]string{"_default": outTopic},
		})
		// Combine kafka checkpoint metadata WITH couchbase membership (which reads
		// bucket/scope/collection from metadata.config). Verifies Metadata.Config preservation
		// and requested-vbIDs-only loading during incremental rebalance.
		cfg.Dcp.Metadata = dcpConfig.Metadata{
			Type:     dcpkafka.MetadataTypeKafka,
			ReadOnly: false,
			Config: map[string]string{
				"topic":             cpTopic,
				"partition":         "4",
				"replicationFactor": "1",
				"bucket":            "checkpoint-bucket-name",
				"scope":             "_default",
				"collection":        "_default",
			},
		}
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
		conn, err := dcpkafka.NewConnectorBuilder(cfg).Build()
		if err != nil {
			t.Fatalf("Build rebalance pod with kafka metadata: %v", err)
		}
		return conn, port
	}

	pod1, port1 := newPod()
	pod2, port2 := newPod()
	stop1 := startConnectorAsync(t, pod1)
	stop2 := startConnectorAsync(t, pod2)

	var totalVBs int
	waitFor(t, 45*time.Second, "two pods split vBuckets with kafka metadata", func() bool {
		b1, e1 := fetchMetrics(port1)
		b2, e2 := fetchMetrics(port2)
		if e1 != nil || e2 != nil {
			return false
		}
		vbT, okT := parseMetricGauge(b1, "cbgo_vbucket_count_current")
		v1, ok1 := parseMetricGauge(b1, "cbgo_active_stream_current")
		v2, ok2 := parseMetricGauge(b2, "cbgo_active_stream_current")
		if !okT || vbT <= 0 || !ok1 || !ok2 {
			return false
		}
		totalVBs = int(vbT)
		return v1 > 0 && v2 > 0 && int(v1+v2) == totalVBs
	})

	agent := newCBAgent(t, env, "live-test")
	for i := range 20 {
		agent.upsert(t, "_default", "_default", fmt.Sprintf("kr1-%02d", i), []byte(`{"phase":1}`), 0)
	}
	consumeTopicUntil(t, env, outTopic, 2, 45*time.Second, func(msgs []kafka.Message) bool {
		seen := make(map[string]struct{}, 20)
		for _, m := range msgs {
			if strings.HasPrefix(string(m.Key), "kr1-") {
				seen[string(m.Key)] = struct{}{}
			}
		}
		return len(seen) >= 20
	})

	// Scale in: stop pod2 so pod1 incrementally adds pod2's vBuckets from Kafka metadata.
	stop2()
	waitFor(t, 45*time.Second, "pod1 reclaims all vBuckets", func() bool {
		b1, e1 := fetchMetrics(port1)
		if e1 != nil {
			return false
		}
		v1, ok1 := parseMetricGauge(b1, "cbgo_active_stream_current")
		return ok1 && int(v1) == totalVBs
	})

	for i := range 10 {
		agent.upsert(t, "_default", "_default", fmt.Sprintf("kr2-%02d", i), []byte(`{"phase":2}`), 0)
	}
	consumeTopicUntil(t, env, outTopic, 2, 45*time.Second, func(msgs []kafka.Message) bool {
		seen := make(map[string]struct{}, 10)
		for _, m := range msgs {
			if strings.HasPrefix(string(m.Key), "kr2-") {
				seen[string(m.Key)] = struct{}{}
			}
		}
		return len(seen) >= 10
	})
	stop1()

	// Verify checkpoints persisted to Kafka topic (and no membership docs leaked into source outTopic).
	if totalTopicEndOffset(t, env, cpTopic) == 0 {
		t.Fatal("expected kafka checkpoint topic to contain persisted offsets")
	}
	all := consumeTopicUntil(t, env, outTopic, 2, 15*time.Second, func(msgs []kafka.Message) bool {
		return len(msgs) >= 30
	})
	for _, m := range all {
		if strings.HasPrefix(string(m.Key), "_connector:") {
			t.Fatalf("membership doc %q leaked into source bucket stream", string(m.Key))
		}
	}
}

func TestConnectMetadataSharedTopicMultiBucketAndClear(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)

	cpTopic := uniqueName("cmd-shared")
	createKafkaTopic(t, env, cpTopic, 2, true, 1048588)

	clCfg := &config.Connector{
		Kafka: config.Kafka{Brokers: env.kafkaBrokers, Balancer: "RoundRobin", ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second},
	}
	clCfg.ApplyDefaults()
	cl, err := gKafka.NewClientWithError(clCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.(io.Closer).Close() }()

	groupName := uniqueName("connect-grp")
	md, err := kMetadata.NewConnectMetadataWithConfig(cl, map[string]string{"topic": cpTopic}, groupName, "live-test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = md.(io.Closer).Close() }()

	mkDoc := func(seq, vbUUID uint64) *models.CheckpointDocument {
		return &models.CheckpointDocument{
			Checkpoint: &models.CheckpointDocumentCheckpoint{
				VbUUID:   vbUUID,
				SeqNo:    seq,
				Snapshot: &models.CheckpointDocumentSnapshot{StartSeqNo: seq, EndSeqNo: seq + 2},
			},
			BucketUUID: "uuid-live",
		}
	}
	if err := md.Save(
		map[uint16]*models.CheckpointDocument{0: mkDoc(42, 700), 1: mkDoc(84, 701), 9: mkDoc(99, 709)},
		map[uint16]bool{0: true, 1: true, 9: true},
		"uuid-live",
	); err != nil {
		t.Fatalf("Connect Save: %v", err)
	}

	// Write noise: different connector, same connector on different bucket, odd-length key, and corrupt vb 3 value.
	w := cl.Producer(nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	err = w.WriteMessages(ctx,
		kafka.Message{
			Topic: cpTopic,
			Key:   []byte(`["other-connector",{"bucket":"live-test","partition":"0"}]`),
			Value: []byte(`{"vbuuid":1,"collectionsManifestUid":1,"bySeqno":9999,"snapshotStartSeqno":9999,"snapshotEndSeqno":9999}`),
		},
		kafka.Message{
			Topic: cpTopic,
			Key:   []byte(fmt.Sprintf(`[%q,{"bucket":"other-bucket","partition":"0"}]`, groupName)),
			Value: []byte(`{"vbuuid":2,"collectionsManifestUid":1,"bySeqno":8888,"snapshotStartSeqno":8888,"snapshotEndSeqno":8888}`),
		},
		kafka.Message{
			Topic: cpTopic,
			Key:   []byte(`["odd-element-key"]`),
			Value: []byte(`{"vbuuid":3,"bySeqno":7777}`),
		},
		kafka.Message{
			Topic: cpTopic,
			Key:   []byte(fmt.Sprintf(`[%q,{"bucket":"live-test","partition":"3"}]`, groupName)),
			Value: []byte(`{corrupt-value`),
		},
	)
	cancel()
	_ = w.Close()
	if err != nil {
		t.Fatalf("seed connect noise: %v", err)
	}

	st, exist, err := md.Load([]uint16{0, 1, 3}, "uuid-live")
	if err != nil || !exist {
		t.Fatalf("Connect Load: exist=%v err=%v", exist, err)
	}
	if _, leaked := st.Load(9); leaked {
		t.Fatal("unrequested vb 9 leaked into connect metadata state")
	}
	if d0, _ := st.Load(0); d0.Checkpoint.SeqNo != 42 || d0.Checkpoint.VbUUID != 700 {
		t.Fatalf("vb 0 overwritten by noise: %+v", d0.Checkpoint)
	}
	if d1, _ := st.Load(1); d1.Checkpoint.SeqNo != 84 || d1.Checkpoint.VbUUID != 701 {
		t.Fatalf("unexpected vb 1: %+v", d1.Checkpoint)
	}
	if d3, _ := st.Load(3); !d3.Corrupted || d3.Checkpoint.SeqNo != 0 {
		t.Fatalf("expected vb 3 Corrupted=true, got %+v", d3)
	}

	if err := md.Clear([]uint16{0, 1}); err != nil {
		t.Fatalf("Connect Clear: %v", err)
	}
	_, existAfter, err := md.Load([]uint16{0, 1}, "uuid-live")
	if err != nil || existAfter {
		t.Fatalf("expected exist=false after Connect Clear, got exist=%v err=%v", existAfter, err)
	}
}
