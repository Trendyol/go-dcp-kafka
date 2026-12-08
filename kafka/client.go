package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Trendyol/go-dcp-kafka/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/protocol"
)

const (
	cleanupPolicyConfigName     = "cleanup.policy"
	defaultConnectOffsetsTopic  = "connect-offsets"
	defaultAdminTimeout         = 30 * time.Second
	defaultDialTimeout          = 10 * time.Second
	defaultConsumerMaxWait      = time.Second
	defaultMetadataFetchMaxWait = 100 * time.Millisecond
	defaultMetadataFetchBytes   = 10 << 20
)

type Client interface {
	GetEndOffsets(topic string, partitions []int) ([]kafka.PartitionOffsets, error)
	GetPartitions(topic string) ([]int, error)
	CreateCompactedTopic(topic string, partition int, replicationFactor int) error
	Producer(completionHandler func(messages []kafka.Message, err error)) *kafka.Writer
	Consumer(topic string, partition int, startOffset int64) *kafka.Reader
	CheckTopicIsCompacted(topic string) error
	CheckTopics(topics []string) error
}

// ContextClient may be implemented by Client instances to honor caller context
// cancellation on metadata lookup calls.
type ContextClient interface {
	GetEndOffsetsContext(ctx context.Context, topic string, partitions []int) ([]kafka.PartitionOffsets, error)
	GetPartitionsContext(ctx context.Context, topic string) ([]int, error)
}

type trackedConn struct {
	net.Conn
	onClose func()
	once    sync.Once
}

func (tc *trackedConn) Close() error {
	err := tc.Conn.Close()
	tc.once.Do(tc.onClose)
	return err
}

type client struct {
	addr        net.Addr
	kafkaClient *kafka.Client
	config      *config.Connector
	transport   *kafka.Transport
	dialer      *kafka.Dialer
	dialCtx     context.Context
	dialCancel  context.CancelFunc
	connsMu     sync.Mutex
	activeConns map[*trackedConn]struct{}
}

func (c *client) adminTimeout() time.Duration {
	if c == nil || c.config == nil {
		return defaultAdminTimeout
	}
	timeout := max(c.config.Kafka.ReadTimeout, c.config.Kafka.WriteTimeout)
	if timeout <= 0 {
		return defaultAdminTimeout
	}
	return timeout
}

func (c *client) adminContext(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	if _, hasDeadline := parent.Deadline(); hasDeadline {
		return parent, func() {}
	}
	return context.WithTimeout(parent, c.adminTimeout())
}

// CancelDial aborts in-flight TCP dials, closes tracked active transport sockets,
// and rejects subsequent dials with non-temporary context.Canceled so kafka.Writer
// retries with MaxAttempts=math.MaxInt unwind promptly on shutdown.
func (c *client) CancelDial() {
	if c == nil {
		return
	}
	if c.dialCancel != nil {
		c.dialCancel()
	}
	if c.transport != nil {
		c.transport.CloseIdleConnections()
	}
	c.connsMu.Lock()
	conns := make([]*trackedConn, 0, len(c.activeConns))
	for tc := range c.activeConns {
		conns = append(conns, tc)
	}
	clear(c.activeConns)
	c.connsMu.Unlock()
	for _, tc := range conns {
		_ = tc.Close()
	}
}

func (c *client) Close() error {
	if c == nil {
		return nil
	}
	c.CancelDial()
	return nil
}

func (c *client) GetEndOffsets(topic string, partitions []int) ([]kafka.PartitionOffsets, error) {
	return c.GetEndOffsetsContext(context.Background(), topic, partitions)
}

func isTransientPartitionOffsetError(err error) bool {
	return errors.Is(err, kafka.NotLeaderForPartition) ||
		errors.Is(err, kafka.LeaderNotAvailable) ||
		errors.Is(err, kafka.BrokerNotAvailable) ||
		errors.Is(err, kafka.UnknownTopicOrPartition) ||
		errors.Is(err, kafka.Unknown)
}

func (c *client) listPartitionOffsetsOnce(
	reqCtx context.Context,
	topic string,
	partitions []int,
) ([]kafka.PartitionOffsets, error) {
	firstReqs := make([]kafka.OffsetRequest, 0, len(partitions))
	lastReqs := make([]kafka.OffsetRequest, 0, len(partitions))
	for _, partition := range partitions {
		firstReqs = append(firstReqs, kafka.FirstOffsetOf(partition))
		lastReqs = append(lastReqs, kafka.LastOffsetOf(partition))
	}

	firstResp, err := c.kafkaClient.ListOffsets(reqCtx, &kafka.ListOffsetsRequest{
		Addr:           c.addr,
		Topics:         map[string][]kafka.OffsetRequest{topic: firstReqs},
		IsolationLevel: kafka.ReadUncommitted,
	})
	if err != nil {
		return nil, err
	}

	firstByPart := make(map[int]int64, len(partitions))
	for _, po := range firstResp.Topics[topic] {
		if po.Error != nil {
			return nil, fmt.Errorf("topic=%s partition=%d: %w", topic, po.Partition, po.Error)
		}
		// In kafka-go ListOffsets v1+, brokers return Timestamp=-1 (which matches
		// kafka.LastOffset), causing FirstOffsetOf results to land in po.LastOffset.
		if po.LastOffset >= 0 {
			firstByPart[po.Partition] = po.LastOffset
		} else {
			firstByPart[po.Partition] = po.FirstOffset
		}
	}

	lastResp, err := c.kafkaClient.ListOffsets(reqCtx, &kafka.ListOffsetsRequest{
		Addr:           c.addr,
		Topics:         map[string][]kafka.OffsetRequest{topic: lastReqs},
		IsolationLevel: kafka.ReadUncommitted,
	})
	if err != nil {
		return nil, err
	}

	offsets := make([]kafka.PartitionOffsets, 0, len(lastResp.Topics[topic]))
	for _, po := range lastResp.Topics[topic] {
		if po.Error != nil {
			return nil, fmt.Errorf("topic=%s partition=%d: %w", topic, po.Partition, po.Error)
		}
		if first, ok := firstByPart[po.Partition]; ok {
			po.FirstOffset = first
		}
		offsets = append(offsets, po)
	}

	return offsets, nil
}

func (c *client) GetEndOffsetsContext(ctx context.Context, topic string, partitions []int) ([]kafka.PartitionOffsets, error) {
	if len(partitions) == 0 {
		return nil, nil
	}

	reqCtx, cancel := c.adminContext(ctx)
	defer cancel()

	// Retry brief leader-election / KRaft partition log initialization windows.
	const maxAttempts = 10
	backoff := 50 * time.Millisecond
	var lastErr error
	for attempt := range maxAttempts {
		offsets, err := c.listPartitionOffsetsOnce(reqCtx, topic, partitions)
		if err == nil {
			return offsets, nil
		}
		if !isTransientPartitionOffsetError(err) || attempt == maxAttempts-1 {
			return nil, err
		}
		if c.transport != nil {
			// Drop cached leader pools so retries re-discover moved partition leaders
			// instead of repeatedly hitting a stale broker for the full MetadataTTL.
			c.transport.CloseIdleConnections()
		}
		lastErr = err
		timer := time.NewTimer(backoff)
		select {
		case <-reqCtx.Done():
			timer.Stop()
			return nil, reqCtx.Err()
		case <-timer.C:
		}
		backoff = min(backoff*2, 300*time.Millisecond)
	}
	return nil, lastErr
}

func parseCleanupPolicy(value string) (hasCompact, hasDelete bool) {
	for token := range strings.SplitSeq(value, ",") {
		switch strings.TrimSpace(token) {
		case "compact":
			hasCompact = true
		case "delete":
			hasDelete = true
		}
	}
	return hasCompact, hasDelete
}

func (c *client) CheckTopicIsCompacted(topic string) error {
	if strings.TrimSpace(topic) == "" {
		return errors.New("topic is empty")
	}
	reqCtx, cancel := c.adminContext(context.Background())
	defer cancel()

	response, err := c.kafkaClient.DescribeConfigs(reqCtx, &kafka.DescribeConfigsRequest{
		Addr: c.addr,
		Resources: []kafka.DescribeConfigRequestResource{
			{
				ResourceType: kafka.ResourceTypeTopic,
				ResourceName: topic,
				ConfigNames:  []string{cleanupPolicyConfigName},
			},
		},
		IncludeSynonyms:      false,
		IncludeDocumentation: false,
	})
	if err != nil {
		return err
	}

	for _, resource := range response.Resources {
		if resource.ResourceType != int8(kafka.ResourceTypeTopic) || resource.ResourceName != topic {
			continue
		}
		if resource.Error != nil {
			return resource.Error
		}
		for _, entity := range resource.ConfigEntries {
			if entity.ConfigName == cleanupPolicyConfigName {
				hasCompact, hasDelete := parseCleanupPolicy(entity.ConfigValue)
				if hasCompact {
					if hasDelete {
						logger.Log.Warn(
							"metadata topic has both compact and delete policies; verify retention will not drop idle checkpoints",
							"topic", topic,
							"cleanupPolicy", entity.ConfigValue,
						)
					}
					return nil
				}
			}
		}
	}

	return fmt.Errorf("topic %q is not compacted", topic)
}

func (c *client) GetPartitions(topic string) ([]int, error) {
	return c.GetPartitionsContext(context.Background(), topic)
}

func (c *client) GetPartitionsContext(ctx context.Context, topic string) ([]int, error) {
	if strings.TrimSpace(topic) == "" {
		return nil, errors.New("topic is empty")
	}
	reqCtx, cancel := c.adminContext(ctx)
	defer cancel()

	response, err := c.kafkaClient.Metadata(reqCtx, &kafka.MetadataRequest{
		Topics: []string{topic},
		Addr:   c.addr,
	})
	if err != nil {
		return nil, err
	}

	for _, responseTopic := range response.Topics {
		if responseTopic.Name != topic {
			continue
		}
		if responseTopic.Error != nil {
			return nil, fmt.Errorf("topic=%s: %w", topic, responseTopic.Error)
		}
		partitions := make([]int, 0, len(responseTopic.Partitions))
		for _, partition := range responseTopic.Partitions {
			partitions = append(partitions, partition.ID)
		}
		return partitions, nil
	}

	return nil, fmt.Errorf("topic=%s: %w", topic, kafka.UnknownTopicOrPartition)
}

func deduplicateTopics(topics []string) ([]string, error) {
	if len(topics) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(topics))
	unique := make([]string, 0, len(topics))
	for _, topic := range topics {
		if strings.TrimSpace(topic) == "" {
			return nil, errors.New("topic name cannot be empty")
		}
		if _, ok := seen[topic]; ok {
			continue
		}
		seen[topic] = struct{}{}
		unique = append(unique, topic)
	}
	return unique, nil
}

func (c *client) CheckTopics(topics []string) error {
	unique, err := deduplicateTopics(topics)
	if err != nil {
		return err
	}
	if len(unique) == 0 {
		return nil
	}

	reqCtx, cancel := c.adminContext(context.Background())
	defer cancel()

	response, err := c.kafkaClient.Metadata(reqCtx, &kafka.MetadataRequest{
		Topics: unique,
		Addr:   c.addr,
	})
	if err != nil {
		return err
	}

	found := make(map[string]error, len(response.Topics))
	for _, responseTopic := range response.Topics {
		found[responseTopic.Name] = responseTopic.Error
	}
	for _, topic := range unique {
		topicErr, ok := found[topic]
		if !ok {
			return fmt.Errorf("topic=%s, err=%w", topic, kafka.UnknownTopicOrPartition)
		}
		if topicErr != nil {
			return fmt.Errorf("topic=%s, err=%w", topic, topicErr)
		}
	}

	return nil
}

func readProtocolBytes(b protocol.Bytes) ([]byte, error) {
	if b == nil {
		return nil, nil
	}
	defer func() { _ = b.Close() }()
	return io.ReadAll(b)
}

func highestControlOffset(records kafka.RecordReader) (int64, bool) {
	stream, ok := records.(*protocol.RecordStream)
	if !ok {
		return 0, false
	}
	var maxOffset int64
	found := false
	for _, entry := range stream.Records {
		if cb, isCtrl := entry.(*protocol.ControlBatch); isCtrl {
			if !found || cb.BaseOffset > maxOffset {
				maxOffset = cb.BaseOffset
				found = true
			}
		}
	}
	return maxOffset, found
}

func drainFetchedRecords(
	records kafka.RecordReader,
	topic string,
	partition int,
	cursor int64,
	emit func(kafka.Message) bool,
) (int64, bool, error) {
	var maxSeen int64 = -1
	for {
		rec, rErr := records.ReadRecord()
		if errors.Is(rErr, io.EOF) {
			return maxSeen, true, nil
		}
		if rErr != nil {
			return maxSeen, false, rErr
		}
		key, kErr := readProtocolBytes(rec.Key)
		if kErr != nil {
			return maxSeen, false, kErr
		}
		val, vErr := readProtocolBytes(rec.Value)
		if vErr != nil {
			return maxSeen, false, vErr
		}
		if rec.Offset > maxSeen {
			maxSeen = rec.Offset
		}
		if cursor != kafka.FirstOffset && rec.Offset < cursor {
			continue
		}
		msg := kafka.Message{
			Topic:     topic,
			Partition: partition,
			Offset:    rec.Offset,
			Key:       key,
			Value:     val,
			Headers:   rec.Headers,
			Time:      rec.Time,
		}
		if !emit(msg) {
			return maxSeen, false, nil
		}
	}
}

func nextFetchCursor(cursor, maxSeen, ctrlOffset int64, hasCtrl bool) (int64, bool) {
	if maxSeen >= 0 {
		next := maxSeen + 1
		if hasCtrl && ctrlOffset+1 > next {
			next = ctrlOffset + 1
		}
		return next, true
	}
	if hasCtrl {
		next := ctrlOffset + 1
		if cursor != kafka.FirstOffset && next <= cursor {
			next = cursor + 1
		}
		return next, true
	}
	return 0, false
}

// FetchPartitionMessages scans a partition from startOffset up to lastOffset via
// direct Fetch RPCs so compacted/purged tail tombstones, retention advances, and
// transactional ControlBatch markers terminate cleanly instead of hanging in
// kafka.Reader.ReadMessage until context timeout.
func (c *client) FetchPartitionMessages(
	ctx context.Context,
	topic string,
	partition int,
	startOffset int64,
	lastOffset int64,
	emit func(kafka.Message) bool,
) error {
	cursor := startOffset
	const maxTransientRetries = 6
	transientRetries := 0
	resetOutOfRange := false

	for cursor == kafka.FirstOffset || cursor < lastOffset {
		resp, err := c.kafkaClient.Fetch(ctx, &kafka.FetchRequest{
			Addr:           c.addr,
			Topic:          topic,
			Partition:      partition,
			Offset:         cursor,
			MinBytes:       1,
			MaxBytes:       defaultMetadataFetchBytes,
			MaxWait:        defaultMetadataFetchMaxWait,
			IsolationLevel: kafka.ReadUncommitted,
		})
		if err != nil {
			if c.retryTransientFetch(ctx, err, &transientRetries, maxTransientRetries) {
				continue
			}
			return err
		}
		records := resp.Records
		if resp.Error != nil {
			closeRecordReader(records)
			nextCur, done, retry, handleErr := c.handleFetchError(
				ctx, resp, cursor, lastOffset, &transientRetries, maxTransientRetries, &resetOutOfRange,
			)
			if handleErr != nil {
				return handleErr
			}
			if done {
				return nil
			}
			if retry {
				cursor = nextCur
				continue
			}
		}
		transientRetries = 0

		ctrlOffset, hasCtrl := highestControlOffset(records)
		maxSeen, keepGoing, drainErr := drainFetchedRecords(records, topic, partition, cursor, emit)
		closeRecordReader(records)
		if drainErr != nil {
			return drainErr
		}
		if !keepGoing {
			return nil
		}
		nextCur, more := nextFetchCursor(cursor, maxSeen, ctrlOffset, hasCtrl)
		if !more {
			return nil
		}
		cursor = nextCur
	}
	return nil
}

func closeRecordReader(records kafka.RecordReader) {
	if closer, ok := records.(io.Closer); ok && closer != nil {
		_ = closer.Close()
	}
}

func (c *client) retryTransientFetch(ctx context.Context, err error, transientRetries *int, maxTransient int) bool {
	if !isTransientPartitionOffsetError(err) || *transientRetries >= maxTransient {
		return false
	}
	*transientRetries++
	if c.transport != nil {
		c.transport.CloseIdleConnections()
	}
	timer := time.NewTimer(time.Duration(*transientRetries) * 50 * time.Millisecond)
	select {
	case <-ctx.Done():
		timer.Stop()
		return false
	case <-timer.C:
		return true
	}
}

func (c *client) handleFetchError(
	ctx context.Context,
	resp *kafka.FetchResponse,
	cursor, lastOffset int64,
	transientRetries *int,
	maxTransient int,
	resetOutOfRange *bool,
) (int64, bool, bool, error) {
	if errors.Is(resp.Error, kafka.OffsetOutOfRange) {
		if resp.LogStartOffset >= lastOffset && resp.LogStartOffset > 0 {
			return 0, true, false, nil
		}
		if cursor != kafka.FirstOffset && resp.LogStartOffset > cursor {
			return resp.LogStartOffset, false, true, nil
		}
		if !*resetOutOfRange {
			*resetOutOfRange = true
			return kafka.FirstOffset, false, true, nil
		}
	}
	if c.retryTransientFetch(ctx, resp.Error, transientRetries, maxTransient) {
		return cursor, false, true, nil
	}
	if ctx.Err() != nil {
		return 0, false, false, ctx.Err()
	}
	return 0, false, false, resp.Error
}

func (c *client) Producer(completionHandler func(messages []kafka.Message, err error)) *kafka.Writer {
	batchSize := c.config.Kafka.ProducerBatchSize
	if batchSize <= 0 {
		batchSize = math.MaxInt
	}
	return &kafka.Writer{
		Addr:                   kafka.TCP(c.config.Kafka.Brokers...),
		Balancer:               c.config.Kafka.GetBalancer(),
		BatchSize:              batchSize,
		BatchBytes:             math.MaxInt,
		BatchTimeout:           time.Nanosecond,
		MaxAttempts:            c.config.Kafka.ProducerMaxAttempts,
		ReadTimeout:            c.config.Kafka.ReadTimeout,
		WriteTimeout:           c.config.Kafka.WriteTimeout,
		RequiredAcks:           kafka.RequiredAcks(c.config.Kafka.RequiredAcks),
		Compression:            kafka.Compression(c.config.Kafka.GetCompression()),
		Transport:              c.transport,
		AllowAutoTopicCreation: c.config.Kafka.AllowAutoTopicCreation,
		Completion:             completionHandler,
	}
}

func (c *client) Consumer(topic string, partition int, startOffset int64) *kafka.Reader {
	readerConfig := kafka.ReaderConfig{
		Brokers:         c.config.Kafka.Brokers,
		Topic:           topic,
		Partition:       partition,
		StartOffset:     startOffset,
		MaxWait:         defaultConsumerMaxWait,
		ReadLagInterval: -1,
	}

	if c.dialer != nil {
		readerConfig.Dialer = c.dialer
	}

	r := kafka.NewReader(readerConfig)
	// segmentio/kafka-go ignores ReaderConfig.StartOffset for non-group partition readers.
	if startOffset != kafka.FirstOffset {
		_ = r.SetOffset(startOffset)
	}
	return r
}

func (c *client) CreateCompactedTopic(topic string, partition int, replicationFactor int) error {
	if strings.TrimSpace(topic) == "" {
		return errors.New("topic is empty")
	}
	if partition <= 0 || partition > math.MaxInt32 {
		return fmt.Errorf("partition must be between 1 and %d (got %d)", math.MaxInt32, partition)
	}
	if replicationFactor <= 0 || replicationFactor > math.MaxInt16 {
		return fmt.Errorf("replicationFactor must be between 1 and %d (got %d)", math.MaxInt16, replicationFactor)
	}

	minInsyncReplicas := min(2, replicationFactor)

	reqCtx, cancel := c.adminContext(context.Background())
	defer cancel()

	response, err := c.kafkaClient.CreateTopics(reqCtx, &kafka.CreateTopicsRequest{
		Addr: c.addr,
		Topics: []kafka.TopicConfig{
			{
				Topic:             topic,
				NumPartitions:     partition,
				ReplicationFactor: replicationFactor,
				ConfigEntries: []kafka.ConfigEntry{{
					ConfigName:  cleanupPolicyConfigName,
					ConfigValue: "compact",
				}, {
					ConfigName:  "min.insync.replicas",
					ConfigValue: strconv.Itoa(minInsyncReplicas),
				}, {
					ConfigName:  "retention.ms",
					ConfigValue: "86400000",
				}, {
					ConfigName:  "max.message.bytes",
					ConfigValue: "1048588",
				}, {
					ConfigName:  "retention.bytes",
					ConfigValue: "-1",
				}, {
					ConfigName:  "segment.bytes",
					ConfigValue: "2097152", // 2MB
				}},
			},
		},
	})
	if err != nil {
		return err
	}

	for topicName, topicError := range response.Errors {
		if topicError != nil {
			return fmt.Errorf("topic=%s: %w", topicName, topicError)
		}
	}

	return nil
}

func buildEffectiveMetadataTopics(cfg *config.Connector) []string {
	if len(cfg.Kafka.MetadataTopics) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(cfg.Kafka.MetadataTopics)+len(cfg.Kafka.CollectionTopicMapping)+2)
	out := make([]string, 0, len(cfg.Kafka.MetadataTopics)+len(cfg.Kafka.CollectionTopicMapping)+2)
	add := func(topic string) {
		t := strings.TrimSpace(topic)
		if t == "" {
			return
		}
		if _, exists := seen[t]; exists {
			return
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	for _, t := range cfg.Kafka.MetadataTopics {
		add(t)
	}
	for _, t := range cfg.Kafka.CollectionTopicMapping {
		add(t)
	}
	add(cfg.Kafka.RejectionLog.Topic)
	switch strings.TrimSpace(cfg.Dcp.Metadata.Type) {
	case "kafka":
		add(cfg.Dcp.Metadata.Config["topic"])
	case "connect":
		if t := strings.TrimSpace(cfg.Dcp.Metadata.Config["topic"]); t != "" {
			add(t)
		} else {
			add(defaultConnectOffsetsTopic)
		}
	}
	slices.Sort(out)
	return out
}

func (c *client) dialTracked(baseDialer *net.Dialer) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		if c.dialCtx.Err() != nil {
			return nil, context.Canceled
		}
		mergedCtx, cancel := context.WithCancel(ctx)
		stop := context.AfterFunc(c.dialCtx, cancel)
		defer func() {
			stop()
			cancel()
		}()
		raw, err := baseDialer.DialContext(mergedCtx, network, address)
		if err != nil {
			if c.dialCtx.Err() != nil {
				return nil, context.Canceled
			}
			return nil, err
		}
		var tc *trackedConn
		tc = &trackedConn{
			Conn: raw,
			onClose: func() {
				c.connsMu.Lock()
				delete(c.activeConns, tc)
				c.connsMu.Unlock()
			},
		}
		c.connsMu.Lock()
		if c.dialCtx.Err() != nil {
			c.connsMu.Unlock()
			_ = raw.Close()
			return nil, context.Canceled
		}
		c.activeConns[tc] = struct{}{}
		c.connsMu.Unlock()
		return tc, nil
	}
}

// NewClientWithError creates a Kafka client and returns any configuration or TLS setup error
// instead of panicking.
func NewClientWithError(cfg *config.Connector) (Client, error) {
	if cfg == nil {
		return nil, errors.New("kafka client config cannot be nil")
	}
	if len(cfg.Kafka.Brokers) == 0 {
		return nil, errors.New("kafka brokers cannot be empty")
	}

	clonedCfg := cfg.Clone()
	addr := kafka.TCP(clonedCfg.Kafka.Brokers...)

	timeout := max(clonedCfg.Kafka.ReadTimeout, clonedCfg.Kafka.WriteTimeout)
	if timeout <= 0 {
		timeout = defaultAdminTimeout
	}

	dialCtx, dialCancel := context.WithCancel(context.Background())
	baseDialer := &net.Dialer{
		Timeout: defaultDialTimeout,
	}

	newClient := &client{
		addr: addr,
		kafkaClient: &kafka.Client{
			Addr:    addr,
			Timeout: timeout,
		},
		config:      clonedCfg,
		dialCtx:     dialCtx,
		dialCancel:  dialCancel,
		activeConns: make(map[*trackedConn]struct{}),
		dialer: &kafka.Dialer{
			Timeout:   defaultDialTimeout,
			DualStack: true,
			ClientID:  clonedCfg.Kafka.ClientID,
		},
	}
	newClient.transport = &kafka.Transport{
		MetadataTTL:    clonedCfg.Kafka.MetadataTTL,
		MetadataTopics: buildEffectiveMetadataTopics(clonedCfg),
		ClientID:       clonedCfg.Kafka.ClientID,
		Dial:           newClient.dialTracked(baseDialer),
	}

	if !clonedCfg.Kafka.SecureConnection {
		if clonedCfg.Kafka.ScramUsername != "" || clonedCfg.Kafka.ScramPassword != "" ||
			strings.TrimSpace(clonedCfg.Kafka.ScramAlgorithm) != "" ||
			clonedCfg.Kafka.RootCA != "" || clonedCfg.Kafka.RootCAPath != "" ||
			clonedCfg.Kafka.InterCA != "" || clonedCfg.Kafka.InterCAPath != "" ||
			(clonedCfg.Kafka.TLS != nil && (clonedCfg.Kafka.TLS.SkipVerify ||
				len(clonedCfg.Kafka.TLS.Cert) > 0 || len(clonedCfg.Kafka.TLS.Key) > 0)) {
			dialCancel()
			return nil, errors.New("kafka: TLS, CA, and SCRAM settings require secureConnection=true")
		}
	}

	if clonedCfg.Kafka.SecureConnection {
		tlsCfg, err := newTLSContentFromConfig(clonedCfg.Kafka)
		if err != nil {
			dialCancel()
			return nil, err
		}

		newClient.transport.TLS = tlsCfg.config
		newClient.transport.SASL = tlsCfg.sasl
		newClient.dialer.TLS = tlsCfg.config
		newClient.dialer.SASLMechanism = tlsCfg.sasl
	}

	newClient.kafkaClient.Transport = newClient.transport
	return newClient, nil
}

func NewClient(cfg *config.Connector) Client {
	c, err := NewClientWithError(cfg)
	if err != nil {
		logger.Log.Error("error while creating kafka client", "error", err)
		panic(err)
	}
	return c
}
