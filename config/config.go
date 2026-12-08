package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/segmentio/kafka-go"
)

const (
	maxProducerBatchSize  = 1_000_000
	maxProducerBatchBytes = 1 << 30 // 1 GiB (matches go-dcp)
	maxConcurrentRequest  = 1024
	redactedSecret        = "*****"

	defaultReadTimeout                 = 30 * time.Second
	defaultWriteTimeout                = 30 * time.Second
	defaultProducerBatchTickerDuration = time.Second
	defaultBatchCommitTickerDuration   = 5 * time.Second
	defaultProducerBatchSize           = 2000
	defaultProducerBatchBytes          = "1mb"
	defaultMetadataTTL                 = 60 * time.Second
	defaultConcurrentRequest           = 4
	defaultDcpPriority                 = config.DcpPriorityHigh
)

// TLS configures optional TLS behavior when Kafka.SecureConnection is true.
// Raw certificate and private key bytes are excluded from YAML/JSON serialization.
type TLS struct {
	Cert       []byte `yaml:"-" json:"-"`
	Key        []byte `yaml:"-" json:"-"`
	SkipVerify bool   `yaml:"skipVerify" json:"skipVerify"`
}

// String formats TLS configuration without exposing raw certificate or private key bytes.
func (t TLS) String() string {
	return fmt.Sprintf(
		"TLS{skipVerify:%t hasCert:%t hasKey:%t}",
		t.SkipVerify, len(t.Cert) > 0, len(t.Key) > 0,
	)
}

// LogValue implements slog.LogValuer with raw certificate/key bytes redacted.
func (t TLS) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Bool("skipVerify", t.SkipVerify),
		slog.Bool("hasCert", len(t.Cert) > 0),
		slog.Bool("hasKey", len(t.Key) > 0),
	)
}

func (t *TLS) clone() *TLS {
	if t == nil {
		return nil
	}
	return &TLS{
		Cert:       bytes.Clone(t.Cert),
		Key:        bytes.Clone(t.Key),
		SkipVerify: t.SkipVerify,
	}
}

func (t *TLS) isZero() bool {
	if t == nil {
		return true
	}
	return !t.SkipVerify && len(t.Cert) == 0 && len(t.Key) == 0
}

func cloneDurationPtr(p *time.Duration) *time.Duration {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

type Kafka struct {
	ProducerBatchBytes        any               `yaml:"producerBatchBytes"`
	BatchCommitTickerDuration *time.Duration    `yaml:"batchCommitTickerDuration"`
	TLS                       *TLS              `yaml:"tls"`
	CollectionTopicMapping    map[string]string `yaml:"collectionTopicMapping"`
	InterCAPath               string            `yaml:"interCAPath"`
	// Non-empty InterCA is redacted to "*****" in MarshalJSON, String, and LogValue.
	InterCA       string `yaml:"interCA"`
	ScramUsername string `yaml:"scramUsername"`
	// Non-empty ScramPassword is redacted to "*****" in MarshalJSON, String, and LogValue.
	ScramPassword  string `yaml:"scramPassword"`
	ScramAlgorithm string `yaml:"scramAlgorithm"`
	RootCAPath     string `yaml:"rootCAPath"`
	// Non-empty RootCA is redacted to "*****" in MarshalJSON, String, and LogValue.
	RootCA                      string        `yaml:"rootCA"`
	ClientID                    string        `yaml:"clientID"`
	Balancer                    string        `yaml:"balancer"`
	Brokers                     []string      `yaml:"brokers"`
	MetadataTopics              []string      `yaml:"metadataTopics"`
	RejectionLog                RejectionLog  `yaml:"rejectionLog"`
	ProducerMaxAttempts         int           `yaml:"producerMaxAttempts"`
	ConcurrentRequest           int           `yaml:"concurrentRequest"`
	ReadTimeout                 time.Duration `yaml:"readTimeout"`
	WriteTimeout                time.Duration `yaml:"writeTimeout"`
	RequiredAcks                int           `yaml:"requiredAcks"`
	ProducerBatchSize           int           `yaml:"producerBatchSize"`
	MetadataTTL                 time.Duration `yaml:"metadataTTL"`
	ProducerBatchTickerDuration time.Duration `yaml:"producerBatchTickerDuration"`
	Compression                 int8          `yaml:"compression"`
	SecureConnection            bool          `yaml:"secureConnection"`
	AllowAutoTopicCreation      bool          `yaml:"allowAutoTopicCreation"`
	PassEventTimeToKafkaTime    bool          `yaml:"passEventTimeToKafkaTime"`
}

type RejectionLog struct {
	Topic        string `yaml:"topic"`
	IncludeValue bool   `yaml:"includeValue"`
}

// ResolveBalancer returns the configured kafka.Balancer without panicking.
func (k *Kafka) ResolveBalancer() (kafka.Balancer, error) {
	if k == nil {
		return &kafka.Hash{}, nil
	}
	switch k.Balancer {
	case "", "Hash":
		return &kafka.Hash{}, nil
	case "LeastBytes":
		return &kafka.LeastBytes{}, nil
	case "RoundRobin":
		return &kafka.RoundRobin{}, nil
	case "ReferenceHash":
		return &kafka.ReferenceHash{}, nil
	case "CRC32Balancer":
		return kafka.CRC32Balancer{}, nil
	case "Murmur2Balancer":
		return kafka.Murmur2Balancer{}, nil
	default:
		return nil, errors.New("invalid kafka balancer method, given: " + k.Balancer)
	}
}

func (k *Kafka) GetBalancer() kafka.Balancer {
	b, err := k.ResolveBalancer()
	if err != nil {
		logger.Log.Error("error while get kafka balancer", "error", err)
		panic(err)
	}
	return b
}

// ResolveCompression validates and returns the configured kafka.Compression without panicking.
func (k *Kafka) ResolveCompression() (kafka.Compression, error) {
	if k == nil {
		return 0, nil
	}
	if k.Compression < 0 || k.Compression > 4 {
		return 0, errors.New("invalid kafka compression method, given: " + strconv.Itoa(int(k.Compression)))
	}
	return kafka.Compression(k.Compression), nil
}

func (k *Kafka) GetCompression() int8 {
	c, err := k.ResolveCompression()
	if err != nil {
		logger.Log.Error("error while get kafka compression", "error", err)
		panic(err)
	}
	return int8(c)
}

// Clone returns a deep copy of Kafka so callers and connector internals share no mutable state.
func (k Kafka) Clone() Kafka {
	cp := k
	cp.BatchCommitTickerDuration = cloneDurationPtr(k.BatchCommitTickerDuration)
	cp.TLS = k.TLS.clone()
	cp.Brokers = slices.Clone(k.Brokers)
	cp.MetadataTopics = slices.Clone(k.MetadataTopics)
	if k.CollectionTopicMapping != nil {
		cp.CollectionTopicMapping = maps.Clone(k.CollectionTopicMapping)
	}
	return cp
}

// MarshalJSON serializes Kafka with non-empty secrets, inline CA PEMs, and embedded URL
// credentials redacted.
func (k Kafka) MarshalJSON() ([]byte, error) {
	type kafkaJSON Kafka
	cp := k
	if cp.ScramPassword != "" {
		cp.ScramPassword = redactedSecret
	}
	if cp.RootCA != "" {
		cp.RootCA = redactedSecret
	}
	if cp.InterCA != "" {
		cp.InterCA = redactedSecret
	}
	if len(cp.Brokers) > 0 {
		cp.Brokers = SanitizeURLs(cp.Brokers)
	}
	return json.Marshal(kafkaJSON(cp))
}

// String formats Kafka config with credentials and TLS key/PEM material redacted.
func (k Kafka) String() string {
	pw := ""
	if k.ScramPassword != "" {
		pw = redactedSecret
	}
	return fmt.Sprintf(
		"Kafka{brokers:%v clientID:%q scramUsername:%q scramPassword:%q secureConnection:%t batchSize:%d concurrentRequest:%d}",
		SanitizeURLs(k.Brokers), k.ClientID, k.ScramUsername, pw, k.SecureConnection, k.ProducerBatchSize, k.ConcurrentRequest,
	)
}

// LogValue implements slog.LogValuer with credentials and TLS key/PEM material redacted.
func (k Kafka) LogValue() slog.Value {
	pw := ""
	if k.ScramPassword != "" {
		pw = redactedSecret
	}
	attrs := []slog.Attr{
		slog.Any("brokers", SanitizeURLs(k.Brokers)),
		slog.String("clientID", k.ClientID),
		slog.String("scramUsername", k.ScramUsername),
		slog.String("scramPassword", pw),
		slog.Bool("secureConnection", k.SecureConnection),
		slog.Bool("hasRootCA", k.RootCA != ""),
		slog.Bool("hasInterCA", k.InterCA != ""),
		slog.Int("producerBatchSize", k.ProducerBatchSize),
		slog.Duration("producerBatchTickerDuration", k.ProducerBatchTickerDuration),
		slog.Int("concurrentRequest", k.ConcurrentRequest),
		slog.Int("requiredAcks", k.RequiredAcks),
	}
	if k.TLS != nil {
		attrs = append(attrs, slog.Any("tls", *k.TLS))
	}
	return slog.GroupValue(attrs...)
}

type Connector struct {
	Kafka Kafka      `yaml:"kafka" mapstructure:"kafka"`
	Dcp   config.Dcp `yaml:",inline" mapstructure:",squash"`
}

// Clone returns a deep copy of Connector.
func (c *Connector) Clone() *Connector {
	if c == nil {
		return nil
	}
	var dcpCopy config.Dcp
	if cloned := c.Dcp.Clone(); cloned != nil {
		dcpCopy = *cloned
	}
	return &Connector{
		Kafka: c.Kafka.Clone(),
		Dcp:   dcpCopy,
	}
}

// MarshalJSON serializes Connector with Kafka and DCP credentials redacted.
func (c Connector) MarshalJSON() ([]byte, error) {
	type connectorJSON Connector
	var dcpCopy config.Dcp
	if cloned := c.Dcp.Clone(); cloned != nil {
		dcpCopy = *cloned
	}
	if dcpCopy.Password != "" {
		dcpCopy.Password = redactedSecret
	}
	if dcpCopy.API.AuthToken != "" {
		dcpCopy.API.AuthToken = redactedSecret
	}
	if len(dcpCopy.Hosts) > 0 {
		dcpCopy.Hosts = SanitizeURLs(dcpCopy.Hosts)
	}
	dcpCopy.Metadata.Config = redactSensitiveStringMap(dcpCopy.Metadata.Config)
	dcpCopy.Dcp.Group.Membership.Config = redactSensitiveStringMap(dcpCopy.Dcp.Group.Membership.Config)
	dcpCopy.LeaderElection.Config = redactSensitiveStringMap(dcpCopy.LeaderElection.Config)
	return json.Marshal(connectorJSON{
		Kafka: c.Kafka,
		Dcp:   dcpCopy,
	})
}

// String formats Connector with Kafka and DCP credentials redacted.
func (c Connector) String() string {
	return fmt.Sprintf("Connector{kafka:%s dcp:%s}", c.Kafka.String(), c.Dcp.String())
}

// LogValue implements slog.LogValuer with Kafka and DCP credentials redacted.
func (c Connector) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Any("kafka", c.Kafka),
		slog.Any("dcp", c.Dcp),
	)
}

func (c *Connector) ApplyDefaults() {
	if c == nil {
		return
	}
	if c.Kafka.ReadTimeout == 0 {
		c.Kafka.ReadTimeout = defaultReadTimeout
	}

	if c.Kafka.WriteTimeout == 0 {
		c.Kafka.WriteTimeout = defaultWriteTimeout
	}

	if c.Kafka.ProducerBatchTickerDuration == 0 {
		c.Kafka.ProducerBatchTickerDuration = defaultProducerBatchTickerDuration
	}

	if c.Kafka.BatchCommitTickerDuration == nil {
		duration := defaultBatchCommitTickerDuration
		c.Kafka.BatchCommitTickerDuration = &duration
	}

	if c.Kafka.ProducerBatchSize == 0 {
		c.Kafka.ProducerBatchSize = defaultProducerBatchSize
	}

	if c.Kafka.ProducerBatchBytes == nil {
		c.Kafka.ProducerBatchBytes = helpers.ResolveUnionIntOrStringValue(defaultProducerBatchBytes)
	}

	if c.Kafka.RequiredAcks == 0 {
		c.Kafka.RequiredAcks = 1
	}

	if c.Kafka.MetadataTTL == 0 {
		c.Kafka.MetadataTTL = defaultMetadataTTL
	}

	if c.Kafka.ProducerMaxAttempts == 0 {
		c.Kafka.ProducerMaxAttempts = math.MaxInt
	}

	if c.Kafka.ConcurrentRequest == 0 {
		c.Kafka.ConcurrentRequest = defaultConcurrentRequest
	}

	if strings.TrimSpace(c.Dcp.Dcp.Config.Priority) == "" {
		c.Dcp.Dcp.Config.Priority = defaultDcpPriority
	}
}

// ParseProducerBatchBytes validates and resolves ProducerBatchBytes without panicking.
func ParseProducerBatchBytes(raw any) (int64, error) {
	if raw == nil {
		return 0, nil
	}
	switch n := raw.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, string:
	case float32:
		f := float64(n)
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f {
			return 0, fmt.Errorf("kafka.producerBatchBytes: must be a whole number of bytes (got %v)", n)
		}
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) || math.Trunc(n) != n {
			return 0, fmt.Errorf("kafka.producerBatchBytes: must be a whole number of bytes (got %v)", n)
		}
	default:
		return 0, fmt.Errorf("kafka.producerBatchBytes: unsupported type %T", raw)
	}
	v, err := helpers.ParseUnionIntOrStringValue(raw)
	if err != nil {
		return 0, fmt.Errorf("kafka.producerBatchBytes: %w", err)
	}
	if v <= 0 {
		return 0, fmt.Errorf("kafka.producerBatchBytes: must be positive (got %d)", v)
	}
	if v > maxProducerBatchBytes {
		return 0, fmt.Errorf("kafka.producerBatchBytes: %d exceeds maximum %d", v, maxProducerBatchBytes)
	}
	return int64(v), nil
}

// Validate checks Kafka connector configuration for invalid, negative, extreme, or inconsistent values.
func (c *Connector) Validate() error {
	if c == nil {
		return errors.New("config cannot be nil")
	}
	k := &c.Kafka
	if err := validateBrokers(k.Brokers); err != nil {
		return err
	}
	if err := validateBatchConfig(k); err != nil {
		return err
	}
	if err := validateProducerConfig(k); err != nil {
		return err
	}
	if err := validateSecurityConfig(k); err != nil {
		return err
	}
	return validateTopicAndIdentifierConfig(k)
}

func validateBrokers(brokers []string) error {
	if len(brokers) == 0 {
		return errors.New("kafka.brokers: at least one broker must be provided")
	}
	for i, b := range brokers {
		if !utf8.ValidString(b) {
			return fmt.Errorf("kafka.brokers[%d]: must be valid UTF-8", i)
		}
		if HasControlChar(b) {
			return fmt.Errorf("kafka.brokers[%d]: contains control character", i)
		}
		trimmed := strings.TrimSpace(b)
		if trimmed == "" || trimmed != b || strings.ContainsAny(b, " \t@") || strings.Contains(b, "://") {
			return fmt.Errorf("kafka.brokers[%d]: invalid broker address %q", i, config.SanitizeURLCredentials(b))
		}
	}
	return nil
}

func validateBatchConfig(k *Kafka) error {
	if k.ProducerBatchSize < 0 || k.ProducerBatchSize > maxProducerBatchSize {
		return fmt.Errorf("kafka.producerBatchSize: must be between 0 and %d (got %d)", maxProducerBatchSize, k.ProducerBatchSize)
	}
	if _, err := ParseProducerBatchBytes(k.ProducerBatchBytes); err != nil {
		return err
	}
	if k.ProducerBatchTickerDuration < 0 {
		return fmt.Errorf("kafka.producerBatchTickerDuration: must be non-negative (got %v)", k.ProducerBatchTickerDuration)
	}
	if k.BatchCommitTickerDuration != nil && *k.BatchCommitTickerDuration < 0 {
		return fmt.Errorf("kafka.batchCommitTickerDuration: must be non-negative (got %v)", *k.BatchCommitTickerDuration)
	}
	if k.ConcurrentRequest < 0 || k.ConcurrentRequest > maxConcurrentRequest {
		return fmt.Errorf("kafka.concurrentRequest: must be between 0 and %d (got %d)", maxConcurrentRequest, k.ConcurrentRequest)
	}
	return nil
}

func validateProducerConfig(k *Kafka) error {
	if k.ProducerMaxAttempts < 0 {
		return fmt.Errorf("kafka.producerMaxAttempts: must be non-negative (got %d)", k.ProducerMaxAttempts)
	}
	if k.ReadTimeout < 0 {
		return fmt.Errorf("kafka.readTimeout: must be non-negative (got %v)", k.ReadTimeout)
	}
	if k.WriteTimeout < 0 {
		return fmt.Errorf("kafka.writeTimeout: must be non-negative (got %v)", k.WriteTimeout)
	}
	if k.MetadataTTL < 0 {
		return fmt.Errorf("kafka.metadataTTL: must be non-negative (got %v)", k.MetadataTTL)
	}
	if k.RequiredAcks < -1 || k.RequiredAcks > 1 {
		return fmt.Errorf("kafka.requiredAcks: must be -1, 0, or 1 (got %d)", k.RequiredAcks)
	}
	if _, err := k.ResolveBalancer(); err != nil {
		return fmt.Errorf("kafka.balancer: %w", err)
	}
	if _, err := k.ResolveCompression(); err != nil {
		return fmt.Errorf("kafka.compression: %w", err)
	}
	return nil
}

func (k *Kafka) hasTLSOrSCRAMSettings() bool {
	return k.ScramUsername != "" || k.ScramPassword != "" || strings.TrimSpace(k.ScramAlgorithm) != "" ||
		k.RootCA != "" || k.RootCAPath != "" || k.InterCA != "" || k.InterCAPath != "" ||
		!k.TLS.isZero()
}

func validateSecurityConfig(k *Kafka) error {
	switch strings.ToUpper(strings.TrimSpace(k.ScramAlgorithm)) {
	case "", "SHA512", "SHA-512", "SHA256", "SHA-256":
	default:
		return fmt.Errorf("kafka.scramAlgorithm: unsupported algorithm %q (expected SHA512 or SHA256)", k.ScramAlgorithm)
	}
	if !utf8.ValidString(k.ScramUsername) || HasControlChar(k.ScramUsername) {
		return errors.New("kafka.scramUsername: must be valid UTF-8 without control characters")
	}
	if !utf8.ValidString(k.ScramPassword) || HasControlChar(k.ScramPassword) {
		return errors.New("kafka.scramPassword: must be valid UTF-8 without control characters")
	}
	if (k.ScramUsername != "") != (k.ScramPassword != "") {
		return errors.New("kafka: scramUsername and scramPassword must both be set or both be empty")
	}
	if !k.SecureConnection && k.hasTLSOrSCRAMSettings() {
		return errors.New("kafka: TLS, CA, and SCRAM settings require secureConnection=true")
	}
	if k.TLS != nil && (len(k.TLS.Cert) > 0) != (len(k.TLS.Key) > 0) {
		return errors.New("kafka.tls: both cert and key must be provided")
	}
	for _, item := range []struct {
		name string
		val  string
	}{
		{"rootCAPath", k.RootCAPath},
		{"interCAPath", k.InterCAPath},
	} {
		if !utf8.ValidString(item.val) {
			return fmt.Errorf("kafka.%s: must be valid UTF-8", item.name)
		}
		if HasControlChar(item.val) {
			return fmt.Errorf("kafka.%s: contains control character", item.name)
		}
	}
	return nil
}

func validateTopicAndIdentifierConfig(k *Kafka) error {
	if !utf8.ValidString(k.ClientID) || HasControlChar(k.ClientID) {
		return errors.New("kafka.clientID: must be valid UTF-8 without control characters")
	}
	for i, topic := range k.MetadataTopics {
		trimmed := strings.TrimSpace(topic)
		if !utf8.ValidString(topic) || HasControlChar(topic) || trimmed == "" || trimmed != topic {
			return fmt.Errorf("kafka.metadataTopics[%d]: invalid topic name %q", i, topic)
		}
	}
	for col, topic := range k.CollectionTopicMapping {
		if !utf8.ValidString(col) || !utf8.ValidString(topic) {
			return errors.New("kafka.collectionTopicMapping: keys and values must be valid UTF-8")
		}
		trimmed := strings.TrimSpace(topic)
		if col == "" || trimmed == "" || trimmed != topic {
			return errors.New("kafka.collectionTopicMapping: keys and values must be non-empty without surrounding whitespace")
		}
		if HasControlChar(topic) {
			return fmt.Errorf("kafka.collectionTopicMapping: topic name for %q contains control character", col)
		}
	}
	if k.RejectionLog.Topic != "" {
		trimmed := strings.TrimSpace(k.RejectionLog.Topic)
		if !utf8.ValidString(k.RejectionLog.Topic) || HasControlChar(k.RejectionLog.Topic) ||
			trimmed == "" || trimmed != k.RejectionLog.Topic {
			return errors.New(
				"kafka.rejectionLog.topic: must be valid non-whitespace UTF-8 without surrounding whitespace or control characters",
			)
		}
	}
	return nil
}

// HasControlChar reports whether s contains ASCII control characters (0x00..0x1F or 0x7F).
func HasControlChar(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

// SanitizeURLs returns a copy of urls with embedded credentials/tokens redacted.
func SanitizeURLs(urls []string) []string {
	if len(urls) == 0 {
		return nil
	}
	out := make([]string, len(urls))
	for i, u := range urls {
		out[i] = config.SanitizeURLCredentials(u)
	}
	return out
}

func isURLSchemeByte(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
		(c >= '0' && c <= '9') || c == '+' || c == '-' || c == '.'
}

func isASCIIAlpha(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func findURLSchemeStart(text string, minStart, sep int) (int, bool) {
	const nsServer = "ns_server"
	if sep-minStart >= len(nsServer) && strings.EqualFold(text[sep-len(nsServer):sep], nsServer) {
		cand := sep - len(nsServer)
		if cand == minStart || (!isURLSchemeByte(text[cand-1]) && text[cand-1] != '_') {
			return cand, true
		}
	}
	start := sep
	for start > minStart && isURLSchemeByte(text[start-1]) {
		start--
	}
	for start < sep && !isASCIIAlpha(text[start]) {
		start++
	}
	return start, start < sep
}

func isHardURLStopByte(c byte) bool {
	if c <= 0x20 || c == 0x7f {
		return true
	}
	switch c {
	case '"', '`', '<', '>', '|':
		return true
	default:
		return false
	}
}

func isSoftURLStopByte(c byte) bool {
	switch c {
	case ',', '\'', ')', ']', '}':
		return true
	default:
		return false
	}
}

func findLastAuthorityAt(text string, from int) int {
	lastAt := -1
	for i := from; i < len(text); i++ {
		c := text[i]
		if isHardURLStopByte(c) {
			break
		}
		if c == ':' && i+2 < len(text) && text[i+1] == '/' && text[i+2] == '/' {
			break
		}
		if c == '@' {
			lastAt = i
		}
	}
	return lastAt
}

func trimURLTokenEnd(text string, minEnd, end int) int {
	tokenEnd := end
	if tokenEnd > minEnd && end < len(text) && text[end] == '"' {
		backslashes := 0
		for i := tokenEnd - 1; i >= minEnd && text[i] == '\\'; i-- {
			backslashes++
		}
		if backslashes%2 == 1 {
			tokenEnd--
		}
	}
	for tokenEnd > minEnd {
		last := text[tokenEnd-1]
		if last != ':' && last != '.' && last != ';' {
			break
		}
		tokenEnd--
	}
	return tokenEnd
}

func findURLTokenBounds(text string, minStart, sep int) (start, tokenEnd, end int, ok bool) {
	start, ok = findURLSchemeStart(text, minStart, sep)
	if !ok {
		return 0, 0, 0, false
	}
	end = sep + 3
	bracketDepth := 0
	parenDepth := 0
	lastAt := -2
	for end < len(text) {
		c := text[end]
		if isHardURLStopByte(c) {
			break
		}
		if c == ':' && end+2 < len(text) && text[end+1] == '/' && text[end+2] == '/' {
			lastAt = -2
			end += 3
			continue
		}
		if isSoftURLStopByte(c) {
			if lastAt == -2 {
				lastAt = findLastAuthorityAt(text, end+1)
			}
			if end >= lastAt {
				// Keep commas inside multi-host authorities or query values unless trailing/followed by whitespace.
				if c == ',' && end+1 < len(text) && !isHardURLStopByte(text[end+1]) {
					end++
					continue
				}
				// Allow balanced parentheses inside URL paths/queries (e.g. /item(1)?token=...).
				if c == ')' && parenDepth > 0 {
					parenDepth--
					end++
					continue
				}
				// Allow balanced brackets inside IPv6 literals or queries; stop after authority when unmatched.
				if c == ']' && bracketDepth > 0 {
					bracketDepth--
					end++
					continue
				}
				break
			}
		}
		switch c {
		case '(':
			parenDepth++
		case '[':
			bracketDepth++
		}
		end++
	}
	return start, trimURLTokenEnd(text, sep+3, end), end, true
}

// SanitizeURLCredentialsInText scans free-form text (such as error messages or logs)
// and redacts credentials and sensitive query/fragment tokens inside embedded
// scheme://... URL tokens while preserving normal prose.
func SanitizeURLCredentialsInText(text string) string {
	if !strings.Contains(text, "://") {
		return text
	}
	var sb strings.Builder
	pos := 0
	for pos < len(text) {
		rel := strings.Index(text[pos:], "://")
		if rel < 0 {
			break
		}
		sep := pos + rel
		start, tokenEnd, end, ok := findURLTokenBounds(text, pos, sep)
		if !ok {
			if sb.Len() > 0 {
				sb.WriteString(text[pos : sep+3])
			}
			pos = sep + 3
			continue
		}
		token := text[start:tokenEnd]
		sanitized := config.SanitizeURLCredentials(token)
		if sanitized != token {
			if sb.Len() == 0 {
				sb.Grow(len(text))
				sb.WriteString(text[:start])
			} else {
				sb.WriteString(text[pos:start])
			}
			sb.WriteString(sanitized)
			sb.WriteString(text[tokenEnd:end])
		} else if sb.Len() > 0 {
			sb.WriteString(text[pos:end])
		}
		pos = end
	}
	if sb.Len() == 0 {
		return text
	}
	sb.WriteString(text[pos:])
	return sb.String()
}

func redactSensitiveStringMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return m
	}
	out := maps.Clone(m)
	for k, v := range out {
		switch {
		case config.IsSensitiveKey(k) && v != "":
			out[k] = redactedSecret
		case strings.EqualFold(k, "hosts") && v != "":
			out[k] = config.SanitizeHostListString(v)
		case strings.Contains(v, "://"):
			out[k] = SanitizeURLCredentialsInText(v)
		}
	}
	return out
}
