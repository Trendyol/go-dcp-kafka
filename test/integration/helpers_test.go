package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	dcpkafka "github.com/Trendyol/go-dcp-kafka"
	"github.com/Trendyol/go-dcp-kafka/config"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/couchbase/gocbcore/v10"
	"github.com/segmentio/kafka-go"
)

type testEnv struct {
	kafkaBrokers []string
	connectURL   string
	cbHost       string
	cbUser       string
	cbPass       string
}

func loadTestEnv() testEnv {
	envOr := func(k, def string) string {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
		return def
	}
	rawBrokers := envOr("KAFKA_BROKERS", "localhost:9092")
	var brokers []string
	for part := range strings.SplitSeq(rawBrokers, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			brokers = append(brokers, trimmed)
		}
	}
	return testEnv{
		kafkaBrokers: brokers,
		connectURL:   strings.TrimRight(envOr("KAFKA_CONNECT_URL", "http://localhost:8083"), "/"),
		cbHost:       envOr("CB_HOST", "localhost:8091"),
		cbUser:       envOr("CB_USERNAME", "user"),
		cbPass:       envOr("CB_PASSWORD", "password"),
	}
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(150 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, desc)
}

func waitForStack(t *testing.T, env testEnv) {
	t.Helper()
	hc := &http.Client{Timeout: 5 * time.Second}
	waitFor(t, 2*time.Minute, "couchbase dcp-test bucket ready", func() bool {
		req, err := http.NewRequestWithContext(
			context.Background(),
			http.MethodGet,
			fmt.Sprintf("http://%s/pools/default/buckets/dcp-test", env.cbHost),
			nil,
		)
		if err != nil {
			return false
		}
		req.SetBasicAuth(env.cbUser, env.cbPass)
		resp, err := hc.Do(req)
		if err != nil {
			return false
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK && strings.Contains(string(body), `"status":"healthy"`)
	})

	kc := &kafka.Client{Addr: kafka.TCP(env.kafkaBrokers...), Timeout: 5 * time.Second}
	waitFor(t, 2*time.Minute, "kafka broker metadata ready", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := kc.Metadata(ctx, &kafka.MetadataRequest{Addr: kc.Addr})
		return err == nil
	})
}

func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

func createKafkaTopic(t *testing.T, env testEnv, topic string, partitions int, compacted bool, maxMsgBytes int) {
	t.Helper()
	kc := &kafka.Client{Addr: kafka.TCP(env.kafkaBrokers...), Timeout: 10 * time.Second}
	var entries []kafka.ConfigEntry
	if compacted {
		entries = append(entries,
			kafka.ConfigEntry{ConfigName: "cleanup.policy", ConfigValue: "compact"},
			kafka.ConfigEntry{ConfigName: "min.insync.replicas", ConfigValue: "1"},
		)
	}
	if maxMsgBytes > 0 {
		entries = append(entries, kafka.ConfigEntry{
			ConfigName:  "max.message.bytes",
			ConfigValue: strconv.Itoa(maxMsgBytes),
		})
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := kc.CreateTopics(ctx, &kafka.CreateTopicsRequest{
		Addr: kc.Addr,
		Topics: []kafka.TopicConfig{{
			Topic:             topic,
			NumPartitions:     partitions,
			ReplicationFactor: 1,
			ConfigEntries:     entries,
		}},
	})
	if err != nil {
		t.Fatalf("CreateTopics(%s): %v", topic, err)
	}
	if topicErr := resp.Errors[topic]; topicErr != nil && !errors.Is(topicErr, kafka.TopicAlreadyExists) {
		t.Fatalf("CreateTopics(%s) error: %v", topic, topicErr)
	}

	waitFor(t, 30*time.Second, "kafka topic "+topic+" ready", func() bool {
		mCtx, mCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer mCancel()
		md, mErr := kc.Metadata(mCtx, &kafka.MetadataRequest{Addr: kc.Addr, Topics: []string{topic}})
		if mErr != nil {
			return false
		}
		for _, rt := range md.Topics {
			if rt.Name == topic && rt.Error == nil && len(rt.Partitions) == partitions {
				reqs := make([]kafka.OffsetRequest, 0, partitions)
				for _, p := range rt.Partitions {
					if p.Error != nil || p.Leader.ID < 0 {
						return false
					}
					reqs = append(reqs, kafka.LastOffsetOf(p.ID))
				}
				lo, loErr := kc.ListOffsets(mCtx, &kafka.ListOffsetsRequest{
					Addr:           kc.Addr,
					Topics:         map[string][]kafka.OffsetRequest{topic: reqs},
					IsolationLevel: kafka.ReadUncommitted,
				})
				if loErr != nil || len(lo.Topics[topic]) != partitions {
					return false
				}
				for _, po := range lo.Topics[topic] {
					if po.Error != nil {
						return false
					}
				}
				return true
			}
		}
		return false
	})
}

func consumeTopicUntil(
	t *testing.T,
	env testEnv,
	topic string,
	partitions int,
	timeout time.Duration,
	doneFn func(msgs []kafka.Message) bool,
) []kafka.Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	msgCh := make(chan kafka.Message, 1024)
	errCh := make(chan error, partitions)
	var wg sync.WaitGroup

	for p := range partitions {
		wg.Add(1)
		go func(partition int) {
			defer wg.Done()
			r := kafka.NewReader(kafka.ReaderConfig{
				Brokers:       env.kafkaBrokers,
				Topic:         topic,
				Partition:     partition,
				StartOffset:   kafka.FirstOffset,
				QueueCapacity: 256,
				MaxBytes:      10e6,
				MaxWait:       200 * time.Millisecond,
			})
			defer func() { _ = r.Close() }()
			for {
				m, err := r.ReadMessage(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					select {
					case errCh <- fmt.Errorf("partition %d: %w", partition, err):
					default:
					}
					return
				}
				select {
				case msgCh <- m:
				case <-ctx.Done():
					return
				}
			}
		}(p)
	}

	var collected []kafka.Message
	for !doneFn(collected) {
		select {
		case m := <-msgCh:
			collected = append(collected, m)
		case err := <-errCh:
			cancel()
			wg.Wait()
			t.Fatalf("reading topic %s failed: %v (collected=%d)", topic, err, len(collected))
		case <-ctx.Done():
			wg.Wait()
			t.Fatalf("timed out reading topic %s after %v (collected=%d)", topic, timeout, len(collected))
		}
	}
	cancel()
	wg.Wait()
	return collected
}

type cbAgent struct {
	agent *gocbcore.Agent
}

func newCBAgent(t *testing.T, env testEnv, bucket string) *cbAgent {
	t.Helper()
	agent, err := gocbcore.CreateAgent(&gocbcore.AgentConfig{
		UserAgent: "go-dcp-kafka-integration",
		SeedConfig: gocbcore.SeedConfig{
			HTTPAddrs: []string{env.cbHost},
		},
		BucketName: bucket,
		SecurityConfig: gocbcore.SecurityConfig{
			Auth: gocbcore.PasswordAuthProvider{
				Username: env.cbUser,
				Password: env.cbPass,
			},
		},
		IoConfig: gocbcore.IoConfig{
			UseCollections:    true,
			UseMutationTokens: true,
		},
	})
	if err != nil {
		t.Fatalf("CreateAgent(%s): %v", bucket, err)
	}
	t.Cleanup(func() { _ = agent.Close() })

	readyCh := make(chan error, 1)
	if _, err := agent.WaitUntilReady(
		time.Now().Add(30*time.Second),
		gocbcore.WaitUntilReadyOptions{},
		func(_ *gocbcore.WaitUntilReadyResult, e error) { readyCh <- e },
	); err != nil {
		t.Fatalf("WaitUntilReady(%s): %v", bucket, err)
	}
	if err := <-readyCh; err != nil {
		t.Fatalf("WaitUntilReady(%s) cb: %v", bucket, err)
	}
	return &cbAgent{agent: agent}
}

func (c *cbAgent) upsertWithToken(t *testing.T, scope, col, key string, value []byte, expiry uint32) gocbcore.MutationToken {
	t.Helper()
	type setRes struct {
		token gocbcore.MutationToken
		err   error
	}
	resCh := make(chan setRes, 1)
	if _, err := c.agent.Set(gocbcore.SetOptions{
		Key:            []byte(key),
		Value:          value,
		Expiry:         expiry,
		ScopeName:      scope,
		CollectionName: col,
		Deadline:       time.Now().Add(10 * time.Second),
	}, func(r *gocbcore.StoreResult, e error) {
		var tok gocbcore.MutationToken
		if r != nil {
			tok = r.MutationToken
		}
		resCh <- setRes{token: tok, err: e}
	}); err != nil {
		t.Fatalf("Set(%s): %v", key, err)
	}
	res := <-resCh
	if res.err != nil {
		t.Fatalf("Set(%s) cb: %v", key, res.err)
	}
	return res.token
}

func (c *cbAgent) upsert(t *testing.T, scope, col, key string, value []byte, expiry uint32) {
	t.Helper()
	_ = c.upsertWithToken(t, scope, col, key, value, expiry)
}

func (c *cbAgent) remove(t *testing.T, scope, col, key string) {
	t.Helper()
	errCh := make(chan error, 1)
	if _, err := c.agent.Delete(gocbcore.DeleteOptions{
		Key:            []byte(key),
		ScopeName:      scope,
		CollectionName: col,
		Deadline:       time.Now().Add(10 * time.Second),
	}, func(_ *gocbcore.DeleteResult, e error) { errCh <- e }); err != nil {
		t.Fatalf("Delete(%s): %v", key, err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("Delete(%s) cb: %v", key, err)
	}
}

func (c *cbAgent) touchLazyExpiry(scope, col, key string) {
	done := make(chan struct{})
	if _, err := c.agent.Get(gocbcore.GetOptions{
		Key:            []byte(key),
		ScopeName:      scope,
		CollectionName: col,
		Deadline:       time.Now().Add(5 * time.Second),
	}, func(_ *gocbcore.GetResult, _ error) { close(done) }); err == nil {
		<-done
	}
}

func cbFlushBucket(t *testing.T, env testEnv, bucket string) {
	t.Helper()
	flushURL := fmt.Sprintf("http://%s/pools/default/buckets/%s/controller/doFlush", env.cbHost, url.PathEscape(bucket))
	hc := &http.Client{Timeout: 30 * time.Second}
	waitFor(t, 45*time.Second, "flush bucket "+bucket, func() bool {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, flushURL, nil)
		if err != nil {
			return false
		}
		req.SetBasicAuth(env.cbUser, env.cbPass)
		resp, err := hc.Do(req)
		if err != nil {
			return false
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})

	statsURL := fmt.Sprintf("http://%s/pools/default/buckets/%s", env.cbHost, url.PathEscape(bucket))
	waitFor(t, 30*time.Second, "bucket "+bucket+" empty", func() bool {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, statsURL, nil)
		if err != nil {
			return false
		}
		req.SetBasicAuth(env.cbUser, env.cbPass)
		resp, err := hc.Do(req)
		if err != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return false
		}
		var info struct {
			BasicStats struct {
				ItemCount int64 `json:"itemCount"`
			} `json:"basicStats"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
			return false
		}
		return info.BasicStats.ItemCount == 0
	})
}

func pickFreePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("pickFreePort: %v", err)
	}
	defer func() { _ = l.Close() }()
	tcpAddr, ok := l.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("unexpected listener addr %T", l.Addr())
	}
	return tcpAddr.Port
}

func fetchMetrics(port int) (string, error) {
	hc := &http.Client{Timeout: 3 * time.Second}
	req, err := http.NewRequestWithContext(
		context.Background(),
		http.MethodGet,
		fmt.Sprintf("http://127.0.0.1:%d/metrics", port),
		nil,
	)
	if err != nil {
		return "", err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GET /metrics returned %d", resp.StatusCode)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func parseMetricGauge(body, name string) (float64, bool) {
	for line := range strings.SplitSeq(body, "\n") {
		if strings.HasPrefix(line, "#") || line == "" {
			continue
		}
		if !strings.HasPrefix(line, name) {
			continue
		}
		rest := line[len(name):]
		if rest == "" || (rest[0] != ' ' && rest[0] != '{') {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err == nil && !math.IsNaN(v) {
			return v, true
		}
	}
	return 0, false
}

func startConnectorAsync(t *testing.T, c dcpkafka.Connector) (stop func()) {
	t.Helper()
	done := make(chan struct{})
	panicCh := make(chan any, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				panicCh <- r
			}
			close(done)
		}()
		c.Start()
	}()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			c.Close()
			select {
			case <-done:
			case <-time.After(30 * time.Second):
				t.Errorf("connector.Start did not exit within 30s after Close")
			}
			select {
			case r := <-panicCh:
				t.Errorf("connector.Start panicked: %v", r)
			default:
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func baseLiveConfig(env testEnv, bucket, groupName string, port int, kCfg config.Kafka) *config.Connector {
	commitZero := time.Duration(0)
	if kCfg.ProducerBatchSize == 0 {
		kCfg.ProducerBatchSize = 50
	}
	if kCfg.ProducerBatchTickerDuration == 0 {
		kCfg.ProducerBatchTickerDuration = 100 * time.Millisecond
	}
	if kCfg.BatchCommitTickerDuration == nil {
		kCfg.BatchCommitTickerDuration = &commitZero
	}
	if kCfg.ProducerBatchBytes == nil {
		kCfg.ProducerBatchBytes = 1024 * 1024
	}
	if len(kCfg.Brokers) == 0 {
		kCfg.Brokers = env.kafkaBrokers
	}
	if kCfg.ReadTimeout == 0 {
		kCfg.ReadTimeout = 10 * time.Second
	}
	if kCfg.WriteTimeout == 0 {
		kCfg.WriteTimeout = 10 * time.Second
	}
	return &config.Connector{
		Dcp: dcpConfig.Dcp{
			Hosts:      []string{env.cbHost},
			Username:   env.cbUser,
			Password:   env.cbPass,
			BucketName: bucket,
			RollbackMitigation: dcpConfig.RollbackMitigation{
				Disabled: true,
			},
			API: dcpConfig.API{
				Port: port,
			},
			Dcp: dcpConfig.ExternalDcp{
				Group: dcpConfig.DCPGroup{
					Name: groupName,
					Membership: dcpConfig.DCPGroupMembership{
						Type:           "static",
						RebalanceDelay: 500 * time.Millisecond,
					},
				},
			},
			Metadata: dcpConfig.Metadata{
				Type:     "couchbase",
				ReadOnly: true,
				Config: map[string]string{
					"bucket":     "checkpoint-bucket-name",
					"scope":      "_default",
					"collection": "_default",
				},
			},
		},
		Kafka: kCfg,
	}
}
