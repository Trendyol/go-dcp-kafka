package config

import (
	"strings"
	"testing"
	"time"
)

func validTestConfig() *Connector {
	c := &Connector{
		Kafka: Kafka{
			Brokers:                []string{"localhost:9092"},
			CollectionTopicMapping: map[string]string{"_default": "events"},
		},
	}
	c.ApplyDefaults()
	return c
}

func TestConnectorValidate(t *testing.T) {
	var nilCfg *Connector
	if err := nilCfg.Validate(); err == nil {
		t.Fatal("expected error for nil config")
	}

	if err := validTestConfig().Validate(); err != nil {
		t.Fatalf("expected valid config, got: %v", err)
	}

	for _, cpType := range []string{"", "   ", "auto", "AUTO", " Auto ", "manual", "MANUAL", " Manual "} {
		cfg := validTestConfig()
		cfg.Dcp.Checkpoint.Type = cpType
		if err := cfg.Validate(); err != nil {
			t.Fatalf("expected checkpoint.type %q valid, got: %v", cpType, err)
		}
	}

	tests := []struct {
		name    string
		mutate  func(*Connector)
		wantSub string
	}{
		{
			name:    "no brokers",
			mutate:  func(c *Connector) { c.Kafka.Brokers = nil },
			wantSub: "kafka.brokers",
		},
		{
			name:    "empty broker",
			mutate:  func(c *Connector) { c.Kafka.Brokers = []string{"   "} },
			wantSub: "kafka.brokers[0]",
		},
		{
			name:    "broker with spaces",
			mutate:  func(c *Connector) { c.Kafka.Brokers = []string{"host 1:9092"} },
			wantSub: "kafka.brokers[0]",
		},
		{
			name:    "broker invalid utf8",
			mutate:  func(c *Connector) { c.Kafka.Brokers = []string{"\xff:9092"} },
			wantSub: "UTF-8",
		},
		{
			name:    "broker control char",
			mutate:  func(c *Connector) { c.Kafka.Brokers = []string{"localhost:9092\n"} },
			wantSub: "control character",
		},
		{
			name:    "negative batch size",
			mutate:  func(c *Connector) { c.Kafka.ProducerBatchSize = -1 },
			wantSub: "producerBatchSize",
		},
		{
			name:    "excessive batch size",
			mutate:  func(c *Connector) { c.Kafka.ProducerBatchSize = maxProducerBatchSize + 1 },
			wantSub: "producerBatchSize",
		},
		{
			name:    "bad batch bytes",
			mutate:  func(c *Connector) { c.Kafka.ProducerBatchBytes = "invalid" },
			wantSub: "producerBatchBytes",
		},
		{
			name:    "negative batch ticker",
			mutate:  func(c *Connector) { c.Kafka.ProducerBatchTickerDuration = -time.Second },
			wantSub: "producerBatchTickerDuration",
		},
		{
			name:    "invalid checkpoint type",
			mutate:  func(c *Connector) { c.Dcp.Checkpoint.Type = "bogus" },
			wantSub: "checkpoint.type",
		},
		{
			name:    "negative concurrent request",
			mutate:  func(c *Connector) { c.Kafka.ConcurrentRequest = -1 },
			wantSub: "concurrentRequest",
		},
		{
			name:    "excessive concurrent request",
			mutate:  func(c *Connector) { c.Kafka.ConcurrentRequest = maxConcurrentRequest + 1 },
			wantSub: "concurrentRequest",
		},
		{
			name:    "negative max attempts",
			mutate:  func(c *Connector) { c.Kafka.ProducerMaxAttempts = -1 },
			wantSub: "producerMaxAttempts",
		},
		{
			name:    "negative read timeout",
			mutate:  func(c *Connector) { c.Kafka.ReadTimeout = -time.Second },
			wantSub: "readTimeout",
		},
		{
			name:    "negative write timeout",
			mutate:  func(c *Connector) { c.Kafka.WriteTimeout = -time.Second },
			wantSub: "writeTimeout",
		},
		{
			name:    "negative metadata ttl",
			mutate:  func(c *Connector) { c.Kafka.MetadataTTL = -time.Second },
			wantSub: "metadataTTL",
		},
		{
			name:    "invalid required acks low",
			mutate:  func(c *Connector) { c.Kafka.RequiredAcks = -2 },
			wantSub: "requiredAcks",
		},
		{
			name:    "invalid required acks high",
			mutate:  func(c *Connector) { c.Kafka.RequiredAcks = 2 },
			wantSub: "requiredAcks",
		},
		{
			name:    "invalid balancer",
			mutate:  func(c *Connector) { c.Kafka.Balancer = "Random" },
			wantSub: "balancer",
		},
		{
			name:    "invalid compression",
			mutate:  func(c *Connector) { c.Kafka.Compression = 5 },
			wantSub: "compression",
		},
		{
			name:    "invalid scram algorithm",
			mutate:  func(c *Connector) { c.Kafka.ScramAlgorithm = "MD5" },
			wantSub: "scramAlgorithm",
		},
		{
			name:    "scram username without password",
			mutate:  func(c *Connector) { c.Kafka.ScramUsername = "alice" },
			wantSub: "scramUsername",
		},
		{
			name:    "tls without secureConnection",
			mutate:  func(c *Connector) { c.Kafka.TLS = &TLS{SkipVerify: true} },
			wantSub: "secureConnection=true",
		},
		{
			name: "scram without secureConnection",
			mutate: func(c *Connector) {
				c.Kafka.ScramUsername = "alice"
				c.Kafka.ScramPassword = "secret"
			},
			wantSub: "secureConnection=true",
		},
		{
			name:    "rootCA without secureConnection",
			mutate:  func(c *Connector) { c.Kafka.RootCA = "pem" },
			wantSub: "secureConnection=true",
		},
		{
			name: "scram password control char",
			mutate: func(c *Connector) {
				c.Kafka.SecureConnection = true
				c.Kafka.ScramUsername = "alice"
				c.Kafka.ScramPassword = "secret\n"
			},
			wantSub: "scramPassword",
		},
		{
			name: "tls cert without key",
			mutate: func(c *Connector) {
				c.Kafka.SecureConnection = true
				c.Kafka.TLS = &TLS{Cert: []byte("cert")}
			},
			wantSub: "both cert and key",
		},
		{
			name:    "rootCAPath control char",
			mutate:  func(c *Connector) { c.Kafka.SecureConnection = true; c.Kafka.RootCAPath = "/tmp/ca\x00.pem" },
			wantSub: "rootCAPath",
		},
		{
			name:    "interCAPath invalid utf8",
			mutate:  func(c *Connector) { c.Kafka.SecureConnection = true; c.Kafka.InterCAPath = "/tmp/\xff.pem" },
			wantSub: "interCAPath",
		},
		{
			name:    "clientID control char",
			mutate:  func(c *Connector) { c.Kafka.ClientID = "bad\r\nid" },
			wantSub: "clientID",
		},
		{
			name:    "empty metadata topic",
			mutate:  func(c *Connector) { c.Kafka.MetadataTopics = []string{" "} },
			wantSub: "metadataTopics",
		},
		{
			name:    "empty mapping collection",
			mutate:  func(c *Connector) { c.Kafka.CollectionTopicMapping = map[string]string{"": "t"} },
			wantSub: "collectionTopicMapping",
		},
		{
			name:    "empty mapping topic",
			mutate:  func(c *Connector) { c.Kafka.CollectionTopicMapping = map[string]string{"_default": ""} },
			wantSub: "collectionTopicMapping",
		},
		{
			name:    "mapping invalid utf8",
			mutate:  func(c *Connector) { c.Kafka.CollectionTopicMapping = map[string]string{"_default": "\xff"} },
			wantSub: "UTF-8",
		},
		{
			name:    "mapping control char",
			mutate:  func(c *Connector) { c.Kafka.CollectionTopicMapping = map[string]string{"_default": "t\x7f"} },
			wantSub: "control character",
		},
		{
			name:    "rejectionLog topic control char",
			mutate:  func(c *Connector) { c.Kafka.RejectionLog.Topic = "dlq\n" },
			wantSub: "rejectionLog.topic",
		},
		{
			name:    "rejectionLog topic whitespace only",
			mutate:  func(c *Connector) { c.Kafka.RejectionLog.Topic = "   " },
			wantSub: "rejectionLog.topic",
		},
		{
			name:    "rejectionLog topic padded whitespace",
			mutate:  func(c *Connector) { c.Kafka.RejectionLog.Topic = " dlq " },
			wantSub: "rejectionLog.topic",
		},
		{
			name:    "metadata topic padded whitespace",
			mutate:  func(c *Connector) { c.Kafka.MetadataTopics = []string{" orders "} },
			wantSub: "metadataTopics",
		},
		{
			name:    "mapping topic padded whitespace",
			mutate:  func(c *Connector) { c.Kafka.CollectionTopicMapping = map[string]string{"_default": " orders"} },
			wantSub: "collectionTopicMapping",
		},
		{
			name:    "broker with URL scheme",
			mutate:  func(c *Connector) { c.Kafka.Brokers = []string{"kafka://broker:9092"} },
			wantSub: "brokers",
		},
		{
			name:    "broker with embedded credentials",
			mutate:  func(c *Connector) { c.Kafka.Brokers = []string{"user:secret@broker:9092"} },
			wantSub: "brokers",
		},
		{
			name:    "broker with whitespace",
			mutate:  func(c *Connector) { c.Kafka.Brokers = []string{"broker 1:9092"} },
			wantSub: "brokers",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConfig()
			tc.mutate(cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantSub)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("expected error containing %q, got %q", tc.wantSub, err.Error())
			}
		})
	}
}
