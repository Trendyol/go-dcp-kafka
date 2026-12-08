package kafka

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/Trendyol/go-dcp-kafka/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/segmentio/kafka-go"
)

const (
	cleanupPolicyConfigName = "cleanup.policy"
	defaultAdminTimeout     = 30 * time.Second
	defaultDialTimeout      = 10 * time.Second
	defaultConsumerMaxWait  = time.Second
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

type client struct {
	addr        net.Addr
	kafkaClient *kafka.Client
	config      *config.Connector
	transport   *kafka.Transport
	dialer      *kafka.Dialer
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

func (c *client) Close() error {
	if c == nil {
		return nil
	}
	if c.transport != nil {
		c.transport.CloseIdleConnections()
	}
	return nil
}

func (c *client) GetEndOffsets(topic string, partitions []int) ([]kafka.PartitionOffsets, error) {
	return c.GetEndOffsetsContext(context.Background(), topic, partitions)
}

func isTransientPartitionOffsetError(err error) bool {
	return errors.Is(err, kafka.NotLeaderForPartition) ||
		errors.Is(err, kafka.LeaderNotAvailable) ||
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

func (c *client) Producer(completionHandler func(messages []kafka.Message, err error)) *kafka.Writer {
	return &kafka.Writer{
		Addr:                   kafka.TCP(c.config.Kafka.Brokers...),
		Balancer:               c.config.Kafka.GetBalancer(),
		BatchSize:              c.config.Kafka.ProducerBatchSize,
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
		Brokers:     c.config.Kafka.Brokers,
		Topic:       topic,
		Partition:   partition,
		StartOffset: startOffset,
		MaxWait:     defaultConsumerMaxWait,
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
	if partition <= 0 {
		return fmt.Errorf("partition must be positive (got %d)", partition)
	}
	if replicationFactor <= 0 {
		return fmt.Errorf("replicationFactor must be positive (got %d)", replicationFactor)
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

	newClient := &client{
		addr: addr,
		kafkaClient: &kafka.Client{
			Addr:    addr,
			Timeout: timeout,
		},
		config: clonedCfg,
		transport: &kafka.Transport{
			MetadataTTL:    clonedCfg.Kafka.MetadataTTL,
			MetadataTopics: clonedCfg.Kafka.MetadataTopics,
			ClientID:       clonedCfg.Kafka.ClientID,
		},
	}

	if !clonedCfg.Kafka.SecureConnection {
		if clonedCfg.Kafka.ScramUsername != "" || clonedCfg.Kafka.ScramPassword != "" ||
			strings.TrimSpace(clonedCfg.Kafka.ScramAlgorithm) != "" ||
			clonedCfg.Kafka.RootCA != "" || clonedCfg.Kafka.RootCAPath != "" ||
			clonedCfg.Kafka.InterCA != "" || clonedCfg.Kafka.InterCAPath != "" ||
			(clonedCfg.Kafka.TLS != nil && (clonedCfg.Kafka.TLS.SkipVerify ||
				len(clonedCfg.Kafka.TLS.Cert) > 0 || len(clonedCfg.Kafka.TLS.Key) > 0)) {
			return nil, errors.New("kafka: TLS, CA, and SCRAM settings require secureConnection=true")
		}
	}

	if clonedCfg.Kafka.SecureConnection {
		tlsCfg, err := newTLSContentFromConfig(clonedCfg.Kafka)
		if err != nil {
			return nil, err
		}

		newClient.transport.TLS = tlsCfg.config
		newClient.transport.SASL = tlsCfg.sasl

		newClient.dialer = &kafka.Dialer{
			Timeout:       defaultDialTimeout,
			DualStack:     true,
			TLS:           tlsCfg.config,
			SASLMechanism: tlsCfg.sasl,
		}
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
