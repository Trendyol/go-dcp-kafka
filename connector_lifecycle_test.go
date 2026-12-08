package dcpkafka

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp-kafka/config"
	"github.com/Trendyol/go-dcp-kafka/couchbase"
	"github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
	"github.com/Trendyol/go-dcp-kafka/kafka/producer"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	dcpCouchbase "github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/logger"
	dcpMetadata "github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
	"github.com/prometheus/client_golang/prometheus"
	sKafka "github.com/segmentio/kafka-go"
	"gopkg.in/yaml.v3"
)

type fakeDcp struct {
	dcp.Dcp
	readyCh     chan struct{}
	startFn     func()
	closeCalled atomic.Int32
	commitCalls atomic.Int32
	setMd       dcpMetadata.Metadata
	cfg         *dcpConfig.Dcp
	collectors  []prometheus.Collector
	evHandler   models.EventHandler
}

func (f *fakeDcp) WaitUntilReady() chan struct{} { return f.readyCh }
func (f *fakeDcp) Start() {
	if f.startFn != nil {
		f.startFn()
	}
}

func (f *fakeDcp) Close() {
	f.closeCalled.Add(1)
	for _, col := range f.collectors {
		if closer, ok := col.(interface{ Close() }); ok {
			closer.Close()
		}
	}
}
func (f *fakeDcp) Commit()                               { f.commitCalls.Add(1) }
func (f *fakeDcp) GetConfig() *dcpConfig.Dcp             { return f.cfg }
func (f *fakeDcp) GetClient() dcpCouchbase.Client        { return nil }
func (f *fakeDcp) SetMetadata(m dcpMetadata.Metadata)    { f.setMd = m }
func (f *fakeDcp) SetEventHandler(h models.EventHandler) { f.evHandler = h }
func (f *fakeDcp) SetMetricCollectors(c ...prometheus.Collector) {
	f.collectors = append(f.collectors, c...)
}

type closeTracker struct {
	closed atomic.Int32
}

func (c *closeTracker) Close() error {
	c.closed.Add(1)
	return nil
}

type fakeKafkaClient struct {
	kafka.Client
	closed atomic.Int32
}

func (f *fakeKafkaClient) Close() error {
	f.closed.Add(1)
	return nil
}

func (f *fakeKafkaClient) Producer(_ func([]sKafka.Message, error)) *sKafka.Writer {
	return &sKafka.Writer{Addr: sKafka.TCP("127.0.0.1:1")}
}

func (f *fakeKafkaClient) CreateCompactedTopic(_ string, _ int, _ int) error { return nil }
func (f *fakeKafkaClient) CheckTopicIsCompacted(_ string) error              { return nil }

type stubMetadata struct {
	dcpMetadata.Metadata
}

func TestDefaultMapper(t *testing.T) {
	mut := couchbase.NewMutateEvent([]byte("k"), []byte("v"), "_default", time.Now(), 1, 0, 1, 1, 1)
	out := DefaultMapper(mut)
	if len(out) != 1 || string(out[0].Key) != "k" || string(out[0].Value) != "v" {
		t.Fatalf("unexpected mutate mapping: %+v", out)
	}
	if DefaultMapper(couchbase.NewDeleteEvent([]byte("k"), nil, "_default", time.Now(), 1, 0, 1, 1, 1)) != nil {
		t.Fatal("expected nil for deletion")
	}
	if DefaultMapper(couchbase.NewExpireEvent([]byte("k"), nil, "_default", time.Now(), 1, 0, 1, 1, 1)) != nil {
		t.Fatal("expected nil for expiration")
	}
	if DefaultMapper(couchbase.Event{}) != nil {
		t.Fatal("expected nil for zero-value event")
	}
	if DefaultMapper(couchbase.Event{IsMutated: true, IsDeleted: true}) != nil {
		t.Fatal("expected nil for conflicting flags")
	}
}

func TestExpandEnvInYAMLNodePreventsInjection(t *testing.T) {
	t.Setenv("TEST_SECRET_PASS", "p@ss\nkafka:\n  brokers: [evil:9092]\n#comment")
	t.Setenv("TEST_BATCH_SIZE", "500")
	t.Setenv("TEST_EMPTY", "")
	t.Setenv("TEST_NULL", "null")
	t.Setenv("TEST_MERGE", "<<")
	t.Setenv("TEST_QUOTED_NUM", "12345")

	yamlContent := `
username: user
password: ${TEST_SECRET_PASS}
bucketName: "${TEST_QUOTED_NUM}"
kafka:
  brokers:
    - localhost:9092
  producerBatchSize: ${TEST_BATCH_SIZE}
  clientID: ${TEST_EMPTY}
  balancer: ${TEST_NULL}
  scramUsername: ${TEST_MERGE}
  rejectionLog:
    topic: ${UNSET_VAR_REMAINS}
`
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")
	if err := os.WriteFile(path, []byte(yamlContent), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := newConnectorConfigFromPath(path)
	if err != nil {
		t.Fatalf("newConnectorConfigFromPath failed: %v", err)
	}
	if len(cfg.Kafka.Brokers) != 1 || cfg.Kafka.Brokers[0] != "localhost:9092" {
		t.Fatalf("YAML injection mutated brokers: %v", cfg.Kafka.Brokers)
	}
	if !strings.Contains(cfg.Dcp.Password, "evil:9092") {
		t.Fatalf("expected literal multiline secret preserved, got %q", cfg.Dcp.Password)
	}
	if cfg.Kafka.ProducerBatchSize != 500 {
		t.Fatalf("expected typed int 500, got %d", cfg.Kafka.ProducerBatchSize)
	}
	if cfg.Dcp.BucketName != "12345" || cfg.Kafka.ClientID != "" || cfg.Kafka.Balancer != "null" || cfg.Kafka.ScramUsername != "<<" {
		t.Fatalf("unexpected special scalar decoding: bucket=%q clientID=%q balancer=%q scram=%q",
			cfg.Dcp.BucketName, cfg.Kafka.ClientID, cfg.Kafka.Balancer, cfg.Kafka.ScramUsername)
	}
	if cfg.Kafka.RejectionLog.Topic != "${UNSET_VAR_REMAINS}" {
		t.Fatalf("expected unset var preserved, got %q", cfg.Kafka.RejectionLog.Topic)
	}
}

func FuzzExpandEnvInYAMLNode(f *testing.F) {
	f.Add("password: ${FOO}\nsize: ${BAR}\n")
	f.Add("key: !!int ${NUM}\n")
	f.Add("empty: \"\"\n")
	f.Fuzz(func(t *testing.T, raw string) {
		var root yaml.Node
		if err := yaml.Unmarshal([]byte(raw), &root); err != nil {
			return
		}
		t.Setenv("FOO", "val\n#c")
		expandEnvInYAMLNode(&root)
	})
}

func TestNewConfigValidateCheckpointAndBuilder(t *testing.T) {
	if _, err := newConfig((*config.Connector)(nil)); err == nil {
		t.Fatal("expected error for nil *config.Connector")
	}
	if _, err := newConfig(12345); err == nil {
		t.Fatal("expected error for unsupported config type")
	}

	orig := &config.Connector{Kafka: config.Kafka{Brokers: []string{"b1:9092"}}}
	cloned, err := newConfig(orig)
	if err != nil {
		t.Fatal(err)
	}
	cloned.Kafka.Brokers[0] = "changed:9092"
	if orig.Kafka.Brokers[0] != "b1:9092" {
		t.Fatal("newConfig mutated caller struct")
	}
	if _, err := newConfig(*orig); err != nil {
		t.Fatal(err)
	}

	for _, okVal := range []string{"", "manual", "auto"} {
		if err := validateCheckpointType(okVal); err != nil {
			t.Fatalf("expected %q valid, got %v", okVal, err)
		}
	}
	if err := validateCheckpointType("bogus"); err == nil {
		t.Fatal("expected error for invalid checkpoint.type")
	}

	// SetLogger must NOT mutate global logger during builder call.
	prevLogger := logger.Log
	customLogger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	b := NewConnectorBuilder(orig).
		SetLogger(customLogger).
		SetBatchMapper(func(_ *models.Batch) [][]message.KafkaMessage { return nil }).
		SetMetricCollectors(prometheus.NewCounter(prometheus.CounterOpts{Name: "test_c", Help: "h"})).
		SetCompletionHandler(producer.DefaultCompletion).
		SetMetadata(&stubMetadata{}).
		SetMetadataFunc(func(dcpCouchbase.Client) dcpMetadata.Metadata { return &stubMetadata{} }).
		SetSinkResponseHandler(nil)
	if logger.Log != prevLogger {
		t.Fatal("SetLogger mutated global logger before Build()")
	}
	if b.mapper != nil || b.batchMapper == nil || !b.loggerSet || len(b.metricCollectors) != 1 {
		t.Fatalf("unexpected builder state: %+v", b)
	}
	b.SetMapper(nil)
	if _, err := b.Build(); err == nil || !strings.Contains(err.Error(), "mapper cannot be nil") {
		t.Fatalf("expected nil mapper error, got %v", err)
	}
}

func TestTopicResolutionAndBatchMapping(t *testing.T) {
	evTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	customTime := evTime.Add(time.Minute)

	c := &connector{
		config: &config.Connector{
			Kafka: config.Kafka{
				CollectionTopicMapping: map[string]string{
					"_default":    "default-topic",
					"shop.orders": "shop-orders-topic",
					"orders":      "generic-orders-topic",
				},
				PassEventTimeToKafkaTime: true,
			},
		},
	}

	if got := c.getTopicName("shop", "orders", "override"); got != "override" {
		t.Fatalf("expected override, got %q", got)
	}
	if got := c.getTopicName("shop", "orders", ""); got != "shop-orders-topic" {
		t.Fatalf("expected scope.collection topic, got %q", got)
	}
	if got := c.getTopicName("other", "orders", ""); got != "generic-orders-topic" {
		t.Fatalf("expected collection fallback topic, got %q", got)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic on unmapped collection")
			}
		}()
		c.getTopicName("", "unmapped", "")
	}()

	var seenEvents []couchbase.Event
	c.mapper = func(e couchbase.Event) []message.KafkaMessage {
		seenEvents = append(seenEvents, e)
		return []message.KafkaMessage{{Key: e.Key, Value: e.Value, EventTime: customTime}}
	}

	_, msgs := c.mapBatchItem(&models.BatchItem{
		Kind:           models.BatchEventDeletion,
		ScopeName:      "shop",
		CollectionName: "orders",
		Key:            []byte("del-1"),
		Value:          []byte("deleted-body"),
		EventTime:      evTime,
		Offset:         models.EventOffset{SeqNo: 7, VbUUID: gocbcore.VbUUID(99)},
	})
	if len(msgs) != 1 || msgs[0].Topic != "shop-orders-topic" || string(msgs[0].Value) != "deleted-body" || !msgs[0].Time.Equal(customTime) {
		t.Fatalf("unexpected delete mapped message: %+v", msgs)
	}
	if seenEvents[0].ScopeName != "shop" || seenEvents[0].VbUuid != 99 || !seenEvents[0].IsDeleted {
		t.Fatalf("unexpected delete event: %+v", seenEvents[0])
	}

	_, expMsgs := c.mapBatchItem(&models.BatchItem{
		Kind:           models.BatchEventExpiration,
		CollectionName: "_default",
		Key:            []byte("exp-1"),
		EventTime:      evTime,
		Offset:         models.EventOffset{SeqNo: 8},
	})
	if len(expMsgs) != 1 || expMsgs[0].Value != nil {
		t.Fatalf("unexpected expire message: %+v", expMsgs)
	}

	_, unknownMsgs := c.mapBatchItem(&models.BatchItem{Kind: models.BatchEventKind(99)})
	if unknownMsgs != nil {
		t.Fatalf("expected nil for unknown event kind, got %+v", unknownMsgs)
	}

	// PassEventTimeToKafkaTime uses item.EventTime when msg.EventTime is zero.
	c.mapper = func(e couchbase.Event) []message.KafkaMessage {
		return []message.KafkaMessage{{Key: e.Key, Value: e.Value}}
	}
	_, mutMsgs := c.mapBatchItem(&models.BatchItem{
		Kind:           models.BatchEventMutation,
		CollectionName: "_default",
		Key:            []byte("mut-1"),
		Value:          []byte("val"),
		EventTime:      evTime,
		Offset:         models.EventOffset{SeqNo: 9},
	})
	if !mutMsgs[0].Time.Equal(evTime) {
		t.Fatalf("expected event time %v, got %v", evTime, mutMsgs[0].Time)
	}
}

func TestHandleBatchIsolatedBatchMapper(t *testing.T) {
	cfg := &config.Connector{
		Kafka: config.Kafka{
			Brokers:                []string{"127.0.0.1:1"},
			CollectionTopicMapping: map[string]string{"_default": "t"},
		},
	}
	cfg.ApplyDefaults()
	p, err := producer.NewProducer(&fakeKafkaClient{}, cfg, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()

	var acked bool
	c := &connector{
		config:   cfg,
		producer: p,
		batchMapper: func(view *models.Batch) [][]message.KafkaMessage {
			// Mutate view slice and return extra trailing entries; must not affect orig batch.
			view.Items[0].CollectionName = "corrupted"
			view.Items = view.Items[:0]
			return [][]message.KafkaMessage{nil, nil, nil}
		},
	}

	batch := &models.Batch{
		Items: []models.BatchItem{{Kind: models.BatchEventMutation, CollectionName: "_default", Offset: models.EventOffset{}}},
	}
	// Empty/nil batch is a no-op.
	if err := c.handleBatch(nil); err != nil {
		t.Fatal(err)
	}
	if err := c.handleBatch(batch); err != nil {
		t.Fatal(err)
	}
	if batch.Items[0].CollectionName != "_default" {
		t.Fatalf("batchMapper mutated original Batch.Items")
	}
	_ = acked
}

func TestConfigureMetadata(t *testing.T) {
	fc := &fakeKafkaClient{}
	fd := &fakeDcp{}

	if !shouldSubstituteNoopMetadata(MetadataTypeKafka, connectorOptions{}) ||
		!shouldSubstituteNoopMetadata(MetadataTypeConnect, connectorOptions{}) ||
		!shouldSubstituteNoopMetadata("custom", connectorOptions{md: &stubMetadata{}}) ||
		shouldSubstituteNoopMetadata(dcpConfig.MetadataTypeCouchbase, connectorOptions{md: &stubMetadata{}}) ||
		shouldSubstituteNoopMetadata("", connectorOptions{mdFunc: func(dcpCouchbase.Client) dcpMetadata.Metadata { return &stubMetadata{} }}) ||
		shouldSubstituteNoopMetadata(dcpConfig.MetadataTypeCouchbase, connectorOptions{}) {
		t.Fatal("unexpected shouldSubstituteNoopMetadata result")
	}

	closer, err := configureMetadata(fc, "", nil, &dcpConfig.Dcp{}, fd, connectorOptions{md: &stubMetadata{}})
	if err != nil || closer != nil || fd.setMd == nil {
		t.Fatalf("explicit md failed: %v", err)
	}

	if _, err := configureMetadata(fc, "", nil, &dcpConfig.Dcp{}, fd, connectorOptions{
		mdFunc: func(dcpCouchbase.Client) dcpMetadata.Metadata { return nil },
	}); err == nil {
		t.Fatal("expected error when mdFunc returns nil")
	}

	closer, err = configureMetadata(fc, MetadataTypeKafka, map[string]string{"topic": "cp"}, &dcpConfig.Dcp{
		Dcp: dcpConfig.ExternalDcp{Group: dcpConfig.DCPGroup{Name: "grp"}},
	}, fd, connectorOptions{})
	if err != nil || closer == nil {
		t.Fatalf("kafka metadata failed: closer=%v err=%v", closer, err)
	}
	_ = closer.Close()

	closer, err = configureMetadata(fc, MetadataTypeConnect, map[string]string{"topic": "custom"}, &dcpConfig.Dcp{
		BucketName: "b",
		Dcp:        dcpConfig.ExternalDcp{Group: dcpConfig.DCPGroup{Name: "grp"}},
	}, fd, connectorOptions{})
	if err != nil || closer == nil {
		t.Fatalf("connect metadata failed: closer=%v err=%v", closer, err)
	}
	_ = closer.Close()
}

func TestConnectorLifecycleAndEventHandler(t *testing.T) {
	commitInterval := 50 * time.Millisecond
	cfg := &config.Connector{
		Kafka: config.Kafka{
			Brokers:                   []string{"127.0.0.1:1"},
			BatchCommitTickerDuration: &commitInterval,
		},
	}
	cfg.ApplyDefaults()
	fc := &fakeKafkaClient{}
	mdClose := &closeTracker{}
	p, err := producer.NewProducer(fc, cfg, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{})
	stopStart := make(chan struct{})
	fd := &fakeDcp{
		readyCh: make(chan struct{}), // never closed to verify stopCh cancels waiter
		startFn: func() {
			close(started)
			<-stopStart
		},
	}

	conn := &connector{
		dcp:                  fd,
		config:               cfg,
		producer:             p,
		kafkaClient:          fc,
		metadataCloser:       mdClose,
		shutdownDrainTimeout: 100 * time.Millisecond,
	}
	fd.SetMetricCollectors(&shutdownHookCollector{onClose: conn.beginShutdown})

	h := &DcpEventHandler{producerBatch: p.ProducerBatch, isShuttingDown: conn.shuttingDown.Load}
	h.BeforeRebalanceStart()
	h.AfterRebalanceStart()
	h.BeforeRebalanceEnd()
	h.AfterRebalanceEnd()
	h.BeforeStreamStart()
	h.AfterStreamStart()
	h.AfterStreamStop()

	done := make(chan struct{})
	go func() {
		defer close(done)
		conn.Start()
	}()
	<-started
	conn.Start() // second Start is a no-op

	close(stopStart)
	conn.Close()
	conn.Close() // idempotent
	<-done

	if !conn.shuttingDown.Load() || !p.IsShuttingDown() {
		t.Fatal("expected shuttingDown latched after Close")
	}
	// BeforeStreamStart must NOT clear stopping once shutdown is latched.
	h.BeforeStreamStart()
	h.BeforeStreamStop()
	if !p.IsStopping() {
		t.Fatal("BeforeStreamStart cleared stopping after shutdown latched")
	}
	if mdClose.closed.Load() == 0 || fc.closed.Load() == 0 {
		t.Fatalf("expected metadata and kafka client closed, got md=%d client=%d", mdClose.closed.Load(), fc.closed.Load())
	}

	var nilConn *connector
	nilConn.Start()
	nilConn.Close()
	if nilConn.GetDcpClient() != nil {
		t.Fatal("expected nil GetDcpClient")
	}
}

func TestConnectorPrintConfigCreateClientAndFatalRepanic(t *testing.T) {
	// printConfiguration must redact secrets and never panic.
	printConfiguration(config.Kafka{
		Brokers:       []string{"kafka://u:secret@localhost:9092"},
		ScramPassword: "top-secret-password",
		RootCA:        "pem-secret",
	})

	// createKafkaClient returns error cleanly on bad TLS config instead of panicking.
	if _, err := createKafkaClient(&config.Connector{
		Kafka: config.Kafka{
			Brokers:          []string{"127.0.0.1:1"},
			SecureConnection: true,
		},
	}); err == nil {
		t.Fatal("expected TLS config error from createKafkaClient")
	}

	// Nil DcpEventHandler methods are safe no-ops.
	var nilHandler *DcpEventHandler
	nilHandler.BeforeRebalanceStart()
	nilHandler.AfterRebalanceStart()
	nilHandler.BeforeRebalanceEnd()
	nilHandler.AfterRebalanceEnd()
	nilHandler.BeforeStreamStart()
	nilHandler.AfterStreamStart()
	nilHandler.BeforeStreamStop()
	nilHandler.AfterStreamStop()

	// handleBatch with regular Mapper filtering all items succeeds cleanly.
	cfg := &config.Connector{
		Kafka: config.Kafka{
			Brokers:                []string{"127.0.0.1:1"},
			CollectionTopicMapping: map[string]string{"_default": "t"},
		},
	}
	cfg.ApplyDefaults()
	p, err := producer.NewProducer(&fakeKafkaClient{}, cfg, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	conn := &connector{
		dcp:      &fakeDcp{readyCh: make(chan struct{})},
		config:   cfg,
		producer: p,
		mapper:   func(couchbase.Event) []message.KafkaMessage { return nil },
	}
	if err := conn.handleBatch(&models.Batch{
		Items: []models.BatchItem{{Kind: models.BatchEventMutation, CollectionName: "_default", Offset: models.EventOffset{}}},
	}); err != nil {
		t.Fatal(err)
	}

	// Latched fatal error during stopping is re-panicked when Start() returns (finite mode safety).
	p.ProducerBatch.Writer = nil
	p.SetStopping(true)
	p.ProcessBatch(1, func(int) (time.Time, []sKafka.Message) {
		return time.Now(), []sKafka.Message{{Topic: "t", Key: []byte("k")}}
	}, nil, nil)
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected Start() to re-panic latched fatal error")
			}
		}()
		conn.Start()
	}()

	// Rebalance hook panics when fatal error is latched and batch is NOT stopping.
	p2, err := producer.NewProducer(&fakeKafkaClient{}, cfg, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p2.Close() }()
	p2.ProducerBatch.Writer = nil
	p2.SetStopping(true)
	p2.ProcessBatch(1, func(int) (time.Time, []sKafka.Message) {
		return time.Now(), []sKafka.Message{{Topic: "t", Key: []byte("k")}}
	}, nil, nil)
	p2.SetStopping(false)
	h := &DcpEventHandler{producerBatch: p2.ProducerBatch}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected BeforeRebalanceStart to panic on latched fatal error")
			}
		}()
		h.BeforeRebalanceStart()
	}()
}
