package dcpkafka

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp-kafka/config"
	"github.com/Trendyol/go-dcp-kafka/couchbase"
	"github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
	"github.com/Trendyol/go-dcp-kafka/kafka/metadata"
	"github.com/Trendyol/go-dcp-kafka/kafka/producer"
	"github.com/Trendyol/go-dcp-kafka/metric"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	dcpCouchbase "github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/logger"
	md "github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/prometheus/client_golang/prometheus"
	sKafka "github.com/segmentio/kafka-go"
	"gopkg.in/yaml.v3"
)

const defaultConnectorShutdownDrainTimeout = 15 * time.Second

var (
	MetadataTypeKafka   = "kafka"
	MetadataTypeConnect = "connect"

	envVarPattern = regexp.MustCompile(`\$\{([^{}]+)\}`)

	defaultNoopListenerTrace tracing.ListenerTrace = (&tracing.TracerComponent{}).
					NewListenerTracerComponent(tracing.RequestSpanContext{}).
					InitializeListenerTrace("Produce", nil)
)

type shutdownHookCollector struct {
	prometheus.Collector
	onClose func()
}

func (s *shutdownHookCollector) Close() {
	if s != nil && s.onClose != nil {
		s.onClose()
	}
}

type Connector interface {
	Start()
	Close()
	GetDcpClient() dcpCouchbase.Client
}

type connector struct {
	dcp                  dcp.Dcp
	mapper               Mapper
	batchMapper          BatchMapper
	producer             producer.Producer
	kafkaClient          kafka.Client
	metadataCloser       io.Closer
	config               *config.Connector
	tracerComponent      atomic.Pointer[tracing.TracerComponent]
	stateMu              sync.Mutex
	commitStopCh         chan struct{}
	commitDoneCh         chan struct{}
	shutdownDrainTimeout time.Duration
	drainTimerMu         sync.Mutex
	drainTimer           *time.Timer
	drainTimerOnce       sync.Once
	drainTimerStopped    bool
	closeOnce            sync.Once
	shuttingDown         atomic.Bool
	explicitClose        atomic.Bool
	drainTimedOut        atomic.Bool
	started              bool
	closing              bool
}

func (c *connector) runCommitLoopWhenReady(stopCh, doneCh chan struct{}) {
	defer close(doneCh)
	if readyCh := c.dcp.WaitUntilReady(); readyCh != nil {
		select {
		case <-readyCh:
		case <-stopCh:
			return
		}
	}
	c.stateMu.Lock()
	isClosing := c.closing
	c.stateMu.Unlock()
	if isClosing {
		return
	}
	c.producer.StartCommitLoop()
}

func (c *connector) Start() {
	if c == nil || c.dcp == nil {
		return
	}
	c.stateMu.Lock()
	if c.started || c.closing {
		c.stateMu.Unlock()
		return
	}
	c.started = true
	stopCh := make(chan struct{})
	c.commitStopCh = stopCh
	var doneCh chan struct{}
	if c.config != nil && c.producer.ProducerBatch != nil &&
		c.config.Kafka.BatchCommitTickerDuration != nil &&
		*c.config.Kafka.BatchCommitTickerDuration > 0 {
		doneCh = make(chan struct{})
		c.commitDoneCh = doneCh
	}
	c.stateMu.Unlock()

	if doneCh != nil {
		go c.runCommitLoopWhenReady(stopCh, doneCh)
	}

	c.tracerComponent.Store(tracing.NewTracerComponent())
	startReturned := false
	defer func() {
		c.stopCommitWaiter()
		var fatal any
		if c.producer.ProducerBatch != nil {
			c.producer.MarkShuttingDown()
			if err := c.producer.Close(); err != nil {
				logger.Log.Error("error while closing producer", "error", err)
			}
			fatal = c.producer.TakeFatalErr()
		}
		if doneCh != nil {
			<-doneCh
		}
		c.closeAuxResources()
		c.stopShutdownDrainTimer()
		if startReturned && fatal != nil {
			panic(fatal)
		}
		if startReturned && c.isFiniteMode() && !c.explicitClose.Load() && c.drainTimedOut.Load() {
			panic(errors.New("finite mode shutdown drain timed out before final Kafka batches completed"))
		}
	}()
	c.dcp.Start()
	startReturned = true
}

func (c *connector) closeAuxResources() {
	if c.metadataCloser != nil {
		if err := c.metadataCloser.Close(); err != nil {
			logger.Log.Error("error while closing metadata store", "error", err)
		}
	}
	if closer, ok := c.kafkaClient.(io.Closer); ok {
		if err := closer.Close(); err != nil {
			logger.Log.Error("error while closing kafka client", "error", err)
		}
	}
}

func (c *connector) isFiniteMode() bool {
	return c != nil && c.config != nil && c.config.Dcp.Dcp.Mode == dcpConfig.DcpModeFinite
}

func (c *connector) armShutdownDrainTimer() {
	c.drainTimerOnce.Do(func() {
		drainTimeout := c.shutdownDrainTimeout
		if drainTimeout <= 0 {
			drainTimeout = defaultConnectorShutdownDrainTimeout
		}
		if c.isFiniteMode() && !c.explicitClose.Load() &&
			(c.shutdownDrainTimeout <= 0 || c.shutdownDrainTimeout == defaultConnectorShutdownDrainTimeout) &&
			c.config.Kafka.WriteTimeout > 0 {
			drainTimeout = max(drainTimeout, c.config.Kafka.WriteTimeout+5*time.Second)
		}
		// Bound shutdown even when Kafka is unreachable and ProducerMaxAttempts is math.MaxInt.
		timer := time.AfterFunc(drainTimeout, func() {
			c.drainTimedOut.Store(true)
			c.producer.Cancel()
			if closer, ok := c.kafkaClient.(io.Closer); ok {
				_ = closer.Close()
			}
		})
		c.drainTimerMu.Lock()
		stopped := c.drainTimerStopped
		if !stopped {
			c.drainTimer = timer
		}
		c.drainTimerMu.Unlock()
		if stopped {
			timer.Stop()
		}
	})
}

func (c *connector) stopShutdownDrainTimer() {
	c.drainTimerMu.Lock()
	c.drainTimerStopped = true
	timer := c.drainTimer
	c.drainTimer = nil
	c.drainTimerMu.Unlock()
	if timer != nil {
		timer.Stop()
	}
}

func (c *connector) beginShutdown() {
	c.shuttingDown.Store(true)
	c.stopCommitWaiter()
	c.producer.MarkShuttingDown()
	c.armShutdownDrainTimer()
}

func (c *connector) stopCommitWaiter() {
	c.stateMu.Lock()
	c.closing = true
	if c.commitStopCh != nil {
		select {
		case <-c.commitStopCh:
		default:
			close(c.commitStopCh)
		}
	}
	c.stateMu.Unlock()
}

func (c *connector) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		c.explicitClose.Store(true)
		if c.producer.ProducerBatch != nil {
			c.producer.ProducerBatch.MarkExplicitClose()
		}
		c.beginShutdown()
		defer func() {
			c.stopShutdownDrainTimer()

			c.stateMu.Lock()
			doneCh := c.commitDoneCh
			c.stateMu.Unlock()
			if doneCh != nil {
				<-doneCh
			}

			c.closeAuxResources()
		}()

		if c.dcp != nil {
			c.dcp.Close()
		}
		if err := c.producer.Close(); err != nil {
			logger.Log.Error("error while closing producer", "error", err)
		}
	})
}

func (c *connector) GetDcpClient() dcpCouchbase.Client {
	if c == nil || c.dcp == nil {
		return nil
	}
	return c.dcp.GetClient()
}

func (c *connector) startListenerTrace() (tracing.ListenerTrace, bool) {
	tc := c.tracerComponent.Load()
	if tc == nil || tc.IsNoop() {
		return defaultNoopListenerTrace, false
	}
	ltc := tc.NewListenerTracerComponent(tracing.RequestSpanContext{})
	return ltc.InitializeListenerTrace("Produce", nil), true
}

func (c *connector) toSegmentioMessages(
	scopeName string,
	collectionName string,
	eventTime time.Time,
	kafkaMessages []message.KafkaMessage,
) []sKafka.Message {
	if len(kafkaMessages) == 0 {
		return nil
	}
	messages := make([]sKafka.Message, 0, len(kafkaMessages))
	for _, msg := range kafkaMessages {
		m := sKafka.Message{
			Topic:   c.getTopicName(scopeName, collectionName, msg.Topic),
			Key:     msg.Key,
			Value:   msg.Value,
			Headers: msg.Headers,
		}
		if c.config.Kafka.PassEventTimeToKafkaTime {
			if !msg.EventTime.IsZero() {
				m.Time = msg.EventTime
			} else {
				m.Time = eventTime
			}
		}
		messages = append(messages, m)
	}
	return messages
}

func (c *connector) mapBatchItem(item *models.BatchItem) (time.Time, []sKafka.Message) {
	var e couchbase.Event
	switch item.Kind {
	case models.BatchEventMutation:
		e = couchbase.NewMutateEvent(
			item.Key, item.Value,
			item.CollectionName, item.EventTime, item.Cas, item.VbID, item.Offset.SeqNo, item.RevNo, item.Offset.VbUUID,
		)
	case models.BatchEventExpiration:
		e = couchbase.NewExpireEvent(
			item.Key, nil,
			item.CollectionName, item.EventTime, item.Cas, item.VbID, item.Offset.SeqNo, item.RevNo, item.Offset.VbUUID,
		)
	case models.BatchEventDeletion:
		e = couchbase.NewDeleteEvent(
			item.Key, item.Value,
			item.CollectionName, item.EventTime, item.Cas, item.VbID, item.Offset.SeqNo, item.RevNo, item.Offset.VbUUID,
		)
	default:
		logger.Log.Warn("skipping unknown DCP batch event kind", "kind", item.Kind)
		return time.Time{}, nil
	}
	e.ScopeName = item.ScopeName

	listenerTrace, shouldFinish := c.startListenerTrace()
	if shouldFinish {
		defer listenerTrace.Finish()
	}
	e.ListenerTrace = listenerTrace

	mapped := c.mapper(e)
	return item.EventTime, c.toSegmentioMessages(item.ScopeName, item.CollectionName, item.EventTime, mapped)
}

func addDCPEventKind(kind models.BatchEventKind, mutations, deletions, expirations *uint64) {
	switch kind {
	case models.BatchEventMutation:
		*mutations++
	case models.BatchEventDeletion:
		*deletions++
	case models.BatchEventExpiration:
		*expirations++
	}
}

func countDCPEventKinds(items []models.BatchItem) (mutations, deletions, expirations uint64) {
	for i := range items {
		addDCPEventKind(items[i].Kind, &mutations, &deletions, &expirations)
	}
	return mutations, deletions, expirations
}

func (c *connector) handleBatch(batch *models.Batch) error {
	if batch == nil || len(batch.Items) == 0 || c.producer.IsClosed() {
		return nil
	}
	origItems := batch.Items
	var mutations, deletions, expirations, skipped uint64
	if c.batchMapper != nil {
		mutations, deletions, expirations = countDCPEventKinds(origItems)
		listenerTrace, shouldFinish := c.startListenerTrace()
		if shouldFinish {
			defer listenerTrace.Finish()
		}
		// Pass an isolated view so batchMapper cannot break batch.Ack via reslicing,
		// in-place item mutation, or premature Ack/Commit calls.
		view := &models.Batch{
			Items: slices.Clone(origItems),
			Bytes: batch.Bytes,
		}
		mapStart := time.Now()
		var mapDur time.Duration
		mapRecorded := false
		defer func() {
			if !mapRecorded {
				mapDur = time.Since(mapStart)
			}
			c.producer.RecordMapperDuration(mapDur)
			c.producer.RecordDCPEvents(mutations, deletions, expirations, skipped)
		}()
		mapped := c.batchMapper(view)
		mapDur = time.Since(mapStart)
		mapRecorded = true
		if len(mapped) > len(origItems) {
			logger.Log.Warn(
				"batch mapper returned more entries than batch items; ignoring trailing entries",
				"mapped", len(mapped),
				"items", len(origItems),
			)
		}
		c.producer.ProcessBatch(
			len(origItems),
			func(i int) (time.Time, []sKafka.Message) {
				item := &origItems[i]
				if i >= len(mapped) || len(mapped[i]) == 0 {
					skipped++
					return item.EventTime, nil
				}
				return item.EventTime, c.toSegmentioMessages(item.ScopeName, item.CollectionName, item.EventTime, mapped[i])
			},
			batch.Ack,
			batch.Commit,
		)
		return nil
	}

	var mapDur time.Duration
	var mappedCount uint64
	defer func() {
		if mappedCount > 0 {
			c.producer.RecordDCPEvents(mutations, deletions, expirations, skipped)
			c.producer.RecordMapperDuration(mapDur)
		}
	}()
	c.producer.ProcessBatch(
		len(origItems),
		func(i int) (time.Time, []sKafka.Message) {
			item := &origItems[i]
			mappedCount++
			addDCPEventKind(item.Kind, &mutations, &deletions, &expirations)
			start := time.Now()
			evTime, msgs := c.mapBatchItem(item)
			mapDur += time.Since(start)
			if len(msgs) == 0 {
				skipped++
			}
			return evTime, msgs
		},
		batch.Ack,
		batch.Commit,
	)
	return nil
}

func (c *connector) getTopicName(scopeName string, collectionName string, messageTopic string) string {
	if messageTopic != "" {
		return messageTopic
	}

	if scopeName != "" {
		if topic := c.config.Kafka.CollectionTopicMapping[scopeName+"."+collectionName]; topic != "" {
			return topic
		}
	}

	topic := c.config.Kafka.CollectionTopicMapping[collectionName]
	if topic == "" {
		err := fmt.Errorf(
			"there is no topic mapping for collection: %s on your configuration",
			collectionName,
		)
		logger.Log.Error("error while get topic name", "error", err)
		panic(err)
	}
	return topic
}

func isYAMLNullLiteral(s string) bool {
	switch s {
	case "~", "null", "Null", "NULL":
		return true
	default:
		return false
	}
}

func expandEnvInYAMLNode(node *yaml.Node) {
	if node == nil {
		return
	}
	if node.Kind == yaml.ScalarNode {
		replaced := false
		expanded := envVarPattern.ReplaceAllStringFunc(node.Value, func(match string) string {
			name := match[2 : len(match)-1]
			if val, exists := os.LookupEnv(name); exists {
				replaced = true
				return val
			}
			return match
		})
		if replaced {
			node.Value = expanded
			// Preserve explicit YAML tags (e.g. !!int ${BATCH_SIZE}). Otherwise clear Tag
			// for unquoted non-empty, non-merge, non-null simple scalars so typed YAML
			// fields decode, while keeping empty strings, merge keys ("<<"), quoted
			// values, null literals, and multiline/comment-bearing strings as !!str.
			switch {
			case node.Style&yaml.TaggedStyle != 0:
			case node.Style == 0 && expanded != "" && expanded != "<<" &&
				!isYAMLNullLiteral(expanded) && !strings.ContainsAny(expanded, "\n\r#"):
				node.Tag = ""
			default:
				node.Tag = "!!str"
			}
		}
		return
	}
	for _, child := range node.Content {
		expandEnvInYAMLNode(child)
	}
}

func newConnectorConfigFromPath(path string) (*config.Connector, error) {
	file, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var root yaml.Node
	if err = yaml.Unmarshal(file, &root); err != nil {
		return nil, err
	}
	expandEnvInYAMLNode(&root)

	var c config.Connector
	if root.Kind != 0 {
		if err = root.Decode(&c); err != nil {
			return nil, err
		}
	}
	return &c, nil
}

func newConfig(cf any) (*config.Connector, error) {
	switch v := cf.(type) {
	case *config.Connector:
		if v == nil {
			return nil, errors.New("config cannot be nil")
		}
		return v.Clone(), nil
	case config.Connector:
		return v.Clone(), nil
	case string:
		return newConnectorConfigFromPath(v)
	default:
		return nil, errors.New("invalid config")
	}
}

type connectorOptions struct {
	mapper              Mapper
	batchMapper         BatchMapper
	sinkResponseHandler kafka.SinkResponseHandler
	completionHandler   func(messages []sKafka.Message, err error)
	md                  md.Metadata
	mdFunc              func(client dcpCouchbase.Client) md.Metadata
	customLogger        *slog.Logger
	metricCollectors    []prometheus.Collector
	loggerSet           bool
	newDcpClientFn      func(*dcpConfig.Dcp, *config.Connector, int64, *connector, connectorOptions) (dcp.Dcp, error)
	createKafkaClientFn func(*config.Connector) (kafka.Client, error)
}

func newDcpClient(
	dcpCfg *dcpConfig.Dcp,
	cfg *config.Connector,
	maxBytes int64,
	conn *connector,
	opts connectorOptions,
) (dcp.Dcp, error) {
	batchCfg := models.BatchConfig{
		MaxEvents:     cfg.Kafka.ProducerBatchSize,
		MaxBytes:      int(maxBytes),
		FlushInterval: cfg.Kafka.ProducerBatchTickerDuration,
		AutoAck:       false,
	}
	if opts.loggerSet {
		return dcp.NewBatchDcpWithLogger(dcpCfg, batchCfg, conn.handleBatch, opts.customLogger)
	}
	return dcp.NewBatchDcp(dcpCfg, batchCfg, conn.handleBatch)
}

func validateCheckpointType(cpType string) error {
	switch cpType {
	case "", "manual":
		return nil
	case "auto":
		logger.Log.Warn("overriding checkpoint.type=\"auto\" with \"manual\" for at-least-once Kafka delivery")
		return nil
	default:
		return fmt.Errorf("checkpoint.type: invalid value %q (expected \"manual\" or \"auto\")", cpType)
	}
}

func configureMetadata(
	kafkaClient kafka.Client,
	metadataType string,
	metadataConfig map[string]string,
	dcpCfg *dcpConfig.Dcp,
	dcpClient dcp.Dcp,
	opts connectorOptions,
) (io.Closer, error) {
	switch {
	case opts.md != nil:
		dcpClient.SetMetadata(opts.md)
		return nil, nil
	case opts.mdFunc != nil:
		custom := opts.mdFunc(dcpClient.GetClient())
		if custom == nil {
			return nil, errors.New("metadata func returned nil")
		}
		dcpClient.SetMetadata(custom)
		return nil, nil
	case metadataType == MetadataTypeKafka:
		kafkaMd, err := metadata.NewKafkaMetadataWithOptions(
			kafkaClient, metadataConfig, dcpCfg.Dcp.Group.Name, dcpCfg.Metadata.ReadOnly,
		)
		if err != nil {
			return nil, fmt.Errorf("kafka metadata: %s", config.SanitizeURLCredentialsInText(err.Error()))
		}
		dcpClient.SetMetadata(kafkaMd)
		closer, _ := kafkaMd.(io.Closer)
		return closer, nil
	case metadataType == MetadataTypeConnect:
		connectMd, err := metadata.NewConnectMetadataWithConfig(
			kafkaClient, metadataConfig, dcpCfg.Dcp.Group.Name, dcpCfg.BucketName,
		)
		if err != nil {
			return nil, fmt.Errorf("connect metadata: %s", config.SanitizeURLCredentialsInText(err.Error()))
		}
		dcpClient.SetMetadata(connectMd)
		closer, _ := connectMd.(io.Closer)
		return closer, nil
	default:
		return nil, nil
	}
}

func isBuiltinDcpMetadataType(metadataType string) bool {
	switch metadataType {
	case "", dcpConfig.MetadataTypeCouchbase, dcpConfig.MetadataTypeFile, dcpConfig.MetadataTypeNoop:
		return true
	default:
		return false
	}
}

func shouldSubstituteNoopMetadata(metadataType string, opts connectorOptions) bool {
	if metadataType == MetadataTypeKafka || metadataType == MetadataTypeConnect {
		return true
	}
	return (opts.md != nil || opts.mdFunc != nil) && !isBuiltinDcpMetadataType(metadataType)
}

func newConnector(cf any, opts connectorOptions) (Connector, error) {
	c, err := newConfig(cf)
	if err != nil {
		return nil, err
	}
	if opts.mapper == nil && opts.batchMapper == nil {
		return nil, errors.New("mapper cannot be nil")
	}
	c.ApplyDefaults()
	if err := c.Validate(); err != nil {
		return nil, err
	}
	maxBytes, err := config.ParseProducerBatchBytes(c.Kafka.ProducerBatchBytes)
	if err != nil {
		return nil, err
	}
	if err := validateCheckpointType(c.Dcp.Checkpoint.Type); err != nil {
		return nil, err
	}

	// go-dcp v1.4.x clones config in GetConfig(), so Checkpoint.Type must be set
	// before constructing the DCP client for manual checkpointing to take effect.
	// go-dcp v1.4.x also validates metadata.type against couchbase/file/noop only,
	// so substitute "noop" only for non-builtin types (kafka/connect/custom) while
	// keeping Metadata.Config and Metadata.ReadOnly intact (couchbase membership
	// reads bucket/cluster config from Metadata.Config, and noop metadata ignores it).
	metadataType := strings.TrimSpace(c.Dcp.Metadata.Type)
	metadataConfig := maps.Clone(c.Dcp.Metadata.Config)
	c.Dcp.Checkpoint.Type = "manual"
	dcpCfg := c.Dcp.Clone()
	if shouldSubstituteNoopMetadata(metadataType, opts) {
		dcpCfg.Metadata.Type = dcpConfig.MetadataTypeNoop
	}

	conn := &connector{
		mapper:               opts.mapper,
		batchMapper:          opts.batchMapper,
		config:               c,
		shutdownDrainTimeout: defaultConnectorShutdownDrainTimeout,
	}
	conn.tracerComponent.Store(tracing.NewTracerComponent())

	succeeded := false
	defer func() {
		if !succeeded {
			_ = conn.producer.Close()
			conn.closeAuxResources()
			if conn.dcp != nil {
				conn.dcp.Close()
			}
		}
	}()

	dcpFactory := opts.newDcpClientFn
	if dcpFactory == nil {
		dcpFactory = newDcpClient
	}
	dcpClient, err := dcpFactory(dcpCfg, c, maxBytes, conn, opts)
	if err != nil {
		logger.Log.Error("dcp error", "error", err)
		return nil, err
	}
	conn.dcp = dcpClient

	if len(opts.metricCollectors) > 0 {
		dcpClient.SetMetricCollectors(opts.metricCollectors...)
	}
	printConfiguration(c.Kafka)

	kafkaFactory := opts.createKafkaClientFn
	if kafkaFactory == nil {
		kafkaFactory = createKafkaClient
	}
	kafkaClient, err := kafkaFactory(c)
	if err != nil {
		return nil, err
	}
	conn.kafkaClient = kafkaClient

	conf := dcpClient.GetConfig()
	mdCloser, err := configureMetadata(kafkaClient, metadataType, metadataConfig, conf, dcpClient, opts)
	if err != nil {
		return nil, err
	}
	conn.metadataCloser = mdCloser

	conn.producer, err = producer.NewProducer(
		kafkaClient, c, dcpClient.Commit, opts.sinkResponseHandler, opts.completionHandler,
	)
	if err != nil {
		logger.Log.Error("kafka error", "error", err)
		return nil, err
	}

	conn.dcp.SetEventHandler(&DcpEventHandler{
		producerBatch:  conn.producer.ProducerBatch,
		isShuttingDown: conn.shuttingDown.Load,
	})

	// Wrap the metric collector with Close() so go-dcp's dcp.close() invokes
	// conn.beginShutdown() unconditionally at the start of SIGTERM/SIGINT/SIGABRT
	// or healthcheck shutdown (even when API.Disabled is true).
	dcpClient.SetMetricCollectors(&shutdownHookCollector{
		Collector: metric.NewMetricCollector(conn.producer),
		onClose:   conn.beginShutdown,
	})

	succeeded = true
	return conn, nil
}

func createKafkaClient(cc *config.Connector) (kafka.Client, error) {
	kafkaClient, err := kafka.NewClientWithError(cc)
	if err != nil {
		logger.Log.Error("error while creating kafka client", "error", err)
		return nil, err
	}

	topics := make([]string, 0, len(cc.Kafka.CollectionTopicMapping))
	for _, topic := range cc.Kafka.CollectionTopicMapping {
		topics = append(topics, topic)
	}

	if !cc.Kafka.AllowAutoTopicCreation && len(topics) > 0 {
		if err := kafkaClient.CheckTopics(topics); err != nil {
			if closer, ok := kafkaClient.(io.Closer); ok {
				_ = closer.Close()
			}
			logger.Log.Error("collection topic mapping error", "error", config.SanitizeURLCredentialsInText(err.Error()))
			return nil, fmt.Errorf("collection topic mapping error: %s", config.SanitizeURLCredentialsInText(err.Error()))
		}
	}

	return kafkaClient, nil
}

func printConfiguration(cfg config.Kafka) {
	configJSON, err := json.Marshal(cfg)
	if err != nil {
		logger.Log.Error("error while marshaling kafka configuration", "error", err)
		return
	}

	dst := &bytes.Buffer{}
	if err := json.Compact(dst, configJSON); err != nil {
		logger.Log.Error("error while formatting kafka configuration", "error", err)
		return
	}

	logger.Log.Info("using kafka config", "config", dst.String())
}

type ConnectorBuilder struct {
	mapper              Mapper
	batchMapper         BatchMapper
	config              any
	sinkResponseHandler kafka.SinkResponseHandler
	completionHandler   func(messages []sKafka.Message, err error)
	md                  md.Metadata
	mdFunc              func(client dcpCouchbase.Client) md.Metadata
	customLogger        *slog.Logger
	metricCollectors    []prometheus.Collector
	loggerSet           bool
}

func NewConnectorBuilder(config any) *ConnectorBuilder {
	return &ConnectorBuilder{
		config: config,
		mapper: DefaultMapper,
	}
}

func (c *ConnectorBuilder) SetMapper(mapper Mapper) *ConnectorBuilder {
	c.mapper = mapper
	c.batchMapper = nil
	return c
}

// SetBatchMapper configures a batch-level mapper invoked on the go-dcp
// BatchConsumer pipeline. Overrides any previously set Mapper.
func (c *ConnectorBuilder) SetBatchMapper(mapper BatchMapper) *ConnectorBuilder {
	c.batchMapper = mapper
	c.mapper = nil
	return c
}

func (c *ConnectorBuilder) SetSinkResponseHandler(sinkResponseHandler kafka.SinkResponseHandler) *ConnectorBuilder {
	c.sinkResponseHandler = sinkResponseHandler
	return c
}

func (c *ConnectorBuilder) SetMetadata(md md.Metadata) *ConnectorBuilder {
	c.md = md
	c.mdFunc = nil
	return c
}

func (c *ConnectorBuilder) SetMetadataFunc(mdFunc func(client dcpCouchbase.Client) md.Metadata) *ConnectorBuilder {
	c.mdFunc = mdFunc
	c.md = nil
	return c
}

func (c *ConnectorBuilder) SetLogger(l *slog.Logger) *ConnectorBuilder {
	c.customLogger = l
	c.loggerSet = true
	return c
}

func (c *ConnectorBuilder) SetMetricCollectors(collectors ...prometheus.Collector) *ConnectorBuilder {
	c.metricCollectors = append(c.metricCollectors, collectors...)
	return c
}

func (c *ConnectorBuilder) SetCompletionHandler(f func(messages []sKafka.Message, err error)) *ConnectorBuilder {
	c.completionHandler = f
	return c
}

func (c *ConnectorBuilder) Build() (Connector, error) {
	return newConnector(c.config, connectorOptions{
		mapper:              c.mapper,
		batchMapper:         c.batchMapper,
		sinkResponseHandler: c.sinkResponseHandler,
		completionHandler:   c.completionHandler,
		md:                  c.md,
		mdFunc:              c.mdFunc,
		customLogger:        c.customLogger,
		metricCollectors:    c.metricCollectors,
		loggerSet:           c.loggerSet,
	})
}
