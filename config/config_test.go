package config

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"math"
	"strings"
	"testing"
	"time"

	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/segmentio/kafka-go"
)

func TestApplyDefaults(t *testing.T) {
	var nilCfg *Connector
	nilCfg.ApplyDefaults() // must not panic

	cfg := &Connector{}
	cfg.ApplyDefaults()

	if cfg.Kafka.ReadTimeout != 30*time.Second {
		t.Fatalf("expected ReadTimeout 30s, got %v", cfg.Kafka.ReadTimeout)
	}
	if cfg.Kafka.WriteTimeout != 30*time.Second {
		t.Fatalf("expected WriteTimeout 30s, got %v", cfg.Kafka.WriteTimeout)
	}
	if cfg.Kafka.ProducerBatchTickerDuration != time.Second {
		t.Fatalf("expected ProducerBatchTickerDuration 1s, got %v", cfg.Kafka.ProducerBatchTickerDuration)
	}
	if cfg.Kafka.ProducerBatchSize != 2000 {
		t.Fatalf("expected ProducerBatchSize 2000, got %d", cfg.Kafka.ProducerBatchSize)
	}
	gotBytes, err := ParseProducerBatchBytes(cfg.Kafka.ProducerBatchBytes)
	if err != nil || gotBytes != 1024*1024 {
		t.Fatalf("expected ProducerBatchBytes 1MiB, got %d (err=%v)", gotBytes, err)
	}
	if cfg.Kafka.RequiredAcks != 1 {
		t.Fatalf("expected RequiredAcks 1, got %d", cfg.Kafka.RequiredAcks)
	}
	if cfg.Kafka.MetadataTTL != 60*time.Second {
		t.Fatalf("expected MetadataTTL 60s, got %v", cfg.Kafka.MetadataTTL)
	}
	if cfg.Kafka.ProducerMaxAttempts != math.MaxInt {
		t.Fatalf("expected ProducerMaxAttempts math.MaxInt, got %d", cfg.Kafka.ProducerMaxAttempts)
	}
	if cfg.Kafka.ConcurrentRequest != 4 {
		t.Fatalf("expected ConcurrentRequest 4, got %d", cfg.Kafka.ConcurrentRequest)
	}
	if cfg.Dcp.Dcp.Config.Priority != dcpConfig.DcpPriorityHigh {
		t.Fatalf("expected Dcp.Config.Priority %q, got %q", dcpConfig.DcpPriorityHigh, cfg.Dcp.Dcp.Config.Priority)
	}
	if cfg.Dcp.Checkpoint.Type != dcpConfig.CheckpointTypeAuto {
		t.Fatalf("expected Checkpoint.Type %q, got %q", dcpConfig.CheckpointTypeAuto, cfg.Dcp.Checkpoint.Type)
	}
	if cfg.Dcp.Checkpoint.Interval != 0 {
		t.Fatalf("expected Checkpoint.Interval left unset for go-dcp native 60s default, got %v", cfg.Dcp.Checkpoint.Interval)
	}

	// Explicit ConcurrentRequest=1, Checkpoint.Type/Interval, and lower/custom DCP priorities must be preserved.
	cfg2 := &Connector{
		Dcp: dcpConfig.Dcp{
			Checkpoint: dcpConfig.Checkpoint{
				Type:     " MANUAL ",
				Interval: 15 * time.Second,
			},
			Dcp: dcpConfig.ExternalDcp{
				Config: dcpConfig.ExternalDcpConfig{
					Priority: dcpConfig.DcpPriorityLow,
				},
			},
		},
		Kafka: Kafka{
			RequiredAcks:      -1,
			ConcurrentRequest: 1,
		},
	}
	cfg2.ApplyDefaults()
	if cfg2.Dcp.Checkpoint.Type != checkpointTypeManual {
		t.Fatalf("expected normalized Checkpoint.Type %q, got %q", checkpointTypeManual, cfg2.Dcp.Checkpoint.Type)
	}
	if cfg2.Dcp.Checkpoint.Interval != 15*time.Second {
		t.Fatalf("expected explicit Checkpoint.Interval 15s preserved, got %v", cfg2.Dcp.Checkpoint.Interval)
	}
	if cfg2.Kafka.RequiredAcks != -1 || cfg2.Kafka.ConcurrentRequest != 1 {
		t.Fatalf("explicit values overwritten: acks=%d concurrent=%d", cfg2.Kafka.RequiredAcks, cfg2.Kafka.ConcurrentRequest)
	}
	if cfg2.Dcp.Dcp.Config.Priority != dcpConfig.DcpPriorityLow {
		t.Fatalf("explicit Dcp.Config.Priority overwritten: got %q", cfg2.Dcp.Dcp.Config.Priority)
	}

	cfg3 := &Connector{
		Dcp: dcpConfig.Dcp{
			Checkpoint: dcpConfig.Checkpoint{
				Type: " Auto ",
			},
			Dcp: dcpConfig.ExternalDcp{
				Config: dcpConfig.ExternalDcpConfig{
					Priority: "   ",
				},
			},
		},
	}
	cfg3.ApplyDefaults()
	if cfg3.Dcp.Dcp.Config.Priority != dcpConfig.DcpPriorityHigh {
		t.Fatalf("expected whitespace Dcp.Config.Priority to default to %q, got %q", dcpConfig.DcpPriorityHigh, cfg3.Dcp.Dcp.Config.Priority)
	}
	if cfg3.Dcp.Checkpoint.Type != dcpConfig.CheckpointTypeAuto {
		t.Fatalf("expected Checkpoint.Type normalized to %q, got %q", dcpConfig.CheckpointTypeAuto, cfg3.Dcp.Checkpoint.Type)
	}

	// Whitespace Checkpoint.Type defaults to "auto"; invalid values stay untouched for Validate().
	cfgWS := &Connector{Dcp: dcpConfig.Dcp{Checkpoint: dcpConfig.Checkpoint{Type: "   "}}}
	cfgWS.ApplyDefaults()
	if cfgWS.Dcp.Checkpoint.Type != dcpConfig.CheckpointTypeAuto {
		t.Fatalf("expected whitespace Checkpoint.Type to default to %q, got %q", dcpConfig.CheckpointTypeAuto, cfgWS.Dcp.Checkpoint.Type)
	}
	cfgBad := &Connector{Dcp: dcpConfig.Dcp{Checkpoint: dcpConfig.Checkpoint{Type: "bogus"}}}
	cfgBad.ApplyDefaults()
	if cfgBad.Dcp.Checkpoint.Type != "bogus" {
		t.Fatalf("expected invalid Checkpoint.Type preserved for Validate(), got %q", cfgBad.Dcp.Checkpoint.Type)
	}
}

func TestCloneIsolation(t *testing.T) {
	var nilCfg *Connector
	if nilCfg.Clone() != nil {
		t.Fatal("expected nil Clone for nil Connector")
	}

	orig := &Connector{
		Dcp: dcpConfig.Dcp{
			Hosts:    []string{"localhost:8091"},
			Password: "secret",
		},
		Kafka: Kafka{
			Brokers:                []string{"b1:9092"},
			MetadataTopics:         []string{"t1"},
			CollectionTopicMapping: map[string]string{"_default": "t1"},
			TLS: &TLS{
				Cert:       []byte("cert-bytes"),
				Key:        []byte("key-bytes"),
				SkipVerify: true,
			},
		},
	}

	cp := orig.Clone()
	cp.Kafka.Brokers[0] = "mutated:9092"
	cp.Kafka.MetadataTopics[0] = "mutated"
	cp.Kafka.CollectionTopicMapping["_default"] = "mutated"
	cp.Kafka.TLS.Cert[0] = 'X'
	cp.Kafka.TLS.Key[0] = 'Y'
	cp.Dcp.Hosts[0] = "other:8091"

	if orig.Kafka.Brokers[0] != "b1:9092" ||
		orig.Kafka.MetadataTopics[0] != "t1" ||
		orig.Kafka.CollectionTopicMapping["_default"] != "t1" ||
		string(orig.Kafka.TLS.Cert) != "cert-bytes" ||
		string(orig.Kafka.TLS.Key) != "key-bytes" ||
		orig.Dcp.Hosts[0] != "localhost:8091" {
		t.Fatal("Clone shared mutable state with original Connector")
	}
}

func TestParseProducerBatchBytes(t *testing.T) {
	tests := []struct {
		name    string
		raw     any
		want    int64
		wantErr bool
	}{
		{name: "nil", raw: nil, want: 0},
		{name: "int", raw: 4096, want: 4096},
		{name: "int64", raw: int64(2048), want: 2048},
		{name: "uint", raw: uint(512), want: 512},
		{name: "string unit", raw: "2mb", want: 2 * 1024 * 1024},
		{name: "float64 whole", raw: float64(1024), want: 1024},
		{name: "float32 whole", raw: float32(1024), want: 1024},
		{name: "float64 fractional", raw: 10.5, wantErr: true},
		{name: "float32 fractional", raw: float32(1.25), wantErr: true},
		{name: "float64 nan", raw: math.NaN(), wantErr: true},
		{name: "float64 inf", raw: math.Inf(1), wantErr: true},
		{name: "float32 inf", raw: float32(math.Inf(-1)), wantErr: true},
		{name: "bool unsupported", raw: true, wantErr: true},
		{name: "zero", raw: 0, wantErr: true},
		{name: "negative", raw: -10, wantErr: true},
		{name: "exceeds max", raw: maxProducerBatchBytes + 1, wantErr: true},
		{name: "bad string", raw: "not-a-size", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseProducerBatchBytes(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for %v, got %d", tc.raw, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %v: %v", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("expected %d, got %d", tc.want, got)
			}
		})
	}
}

func TestBalancerAndCompression(t *testing.T) {
	var nilKafka *Kafka
	if _, err := nilKafka.ResolveBalancer(); err != nil {
		t.Fatalf("nil ResolveBalancer error: %v", err)
	}
	if _, err := nilKafka.ResolveCompression(); err != nil {
		t.Fatalf("nil ResolveCompression error: %v", err)
	}

	balancers := []struct {
		name string
		want func(kafka.Balancer) bool
	}{
		{"", func(b kafka.Balancer) bool { _, ok := b.(*kafka.Hash); return ok }},
		{"Hash", func(b kafka.Balancer) bool { _, ok := b.(*kafka.Hash); return ok }},
		{"LeastBytes", func(b kafka.Balancer) bool { _, ok := b.(*kafka.LeastBytes); return ok }},
		{"RoundRobin", func(b kafka.Balancer) bool { _, ok := b.(*kafka.RoundRobin); return ok }},
		{"ReferenceHash", func(b kafka.Balancer) bool { _, ok := b.(*kafka.ReferenceHash); return ok }},
		{"CRC32Balancer", func(b kafka.Balancer) bool { _, ok := b.(kafka.CRC32Balancer); return ok }},
		{"Murmur2Balancer", func(b kafka.Balancer) bool { _, ok := b.(kafka.Murmur2Balancer); return ok }},
	}
	for _, tc := range balancers {
		k := &Kafka{Balancer: tc.name}
		if !tc.want(k.GetBalancer()) {
			t.Fatalf("unexpected balancer type for %q", tc.name)
		}
	}

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic on invalid GetBalancer")
			}
		}()
		(&Kafka{Balancer: "Invalid"}).GetBalancer()
	}()

	for c := range int8(5) {
		k := &Kafka{Compression: c}
		if k.GetCompression() != c {
			t.Fatalf("expected compression %d", c)
		}
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic on invalid GetCompression")
			}
		}()
		(&Kafka{Compression: 9}).GetCompression()
	}()
}

func TestRedactionInJSONStringAndSlog(t *testing.T) {
	cfg := Connector{
		Dcp: dcpConfig.Dcp{
			Hosts:    []string{"http://cbuser:cbpass@localhost:8091"},
			Password: "dcp-secret-password",
			API:      dcpConfig.API{AuthToken: "api-secret-token"},
			Metadata: dcpConfig.Metadata{
				Config: map[string]string{
					"password": "meta-secret-password",
					"hosts":    "http://u:p@127.0.0.1:8091",
					"url":      "https://tok:val@example.com/path",
					"topic":    "checkpoints",
				},
			},
		},
		Kafka: Kafka{
			Brokers:       []string{"kafka://kuser:kpass@broker:9092"},
			ScramUsername: "scram-user",
			ScramPassword: "scram-secret-password",
			RootCA:        "-----BEGIN CERTIFICATE-----\nROOTSECRET\n-----END CERTIFICATE-----",
			InterCA:       "-----BEGIN CERTIFICATE-----\nINTERSECRET\n-----END CERTIFICATE-----",
			TLS: &TLS{
				Cert:       []byte("CLIENT-CERT-SECRET"),
				Key:        []byte("CLIENT-KEY-SECRET"),
				SkipVerify: false,
			},
		},
	}

	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}
	out := string(data)
	for _, secret := range []string{
		"dcp-secret-password",
		"api-secret-token",
		"meta-secret-password",
		"scram-secret-password",
		"ROOTSECRET",
		"INTERSECRET",
		"CLIENT-CERT-SECRET",
		"CLIENT-KEY-SECRET",
		"cbpass",
		"kpass",
	} {
		if strings.Contains(out, secret) {
			t.Fatalf("secret %q leaked in MarshalJSON: %s", secret, out)
		}
	}
	if !strings.Contains(out, `"ScramPassword":"*****"`) ||
		!strings.Contains(out, `"RootCA":"*****"`) ||
		!strings.Contains(out, `"InterCA":"*****"`) {
		t.Fatalf("expected redacted markers in JSON: %s", out)
	}

	str := cfg.String()
	for _, secret := range []string{"scram-secret-password", "ROOTSECRET", "CLIENT-KEY-SECRET", "kpass"} {
		if strings.Contains(str, secret) {
			t.Fatalf("secret %q leaked in String(): %s", secret, str)
		}
	}

	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, nil))
	log.Info("cfg", "connector", cfg, "tls", *cfg.Kafka.TLS)
	logged := buf.String()
	for _, secret := range []string{"scram-secret-password", "ROOTSECRET", "INTERSECRET", "CLIENT-KEY-SECRET", "kpass"} {
		if strings.Contains(logged, secret) {
			t.Fatalf("secret %q leaked in slog: %s", secret, logged)
		}
	}
	if !strings.Contains(cfg.Kafka.TLS.String(), "hasKey:true") {
		t.Fatalf("unexpected TLS.String(): %s", cfg.Kafka.TLS.String())
	}
}

func TestSanitizeURLCredentialsInText(t *testing.T) {
	tests := []struct {
		name       string
		in         string
		mustNot    string
		mustRemain string
	}{
		{name: "plain prose email", in: "contact ops@example.com now", mustRemain: "ops@example.com"},
		{name: "basic url", in: "dial http://alice:s3cr3t@host:8091/foo failed", mustNot: "s3cr3t", mustRemain: "host:8091/foo"},
		{name: "userinfo comma paren", in: "err (https://u:p,a)b@host:443/x).", mustNot: "p,a)b", mustRemain: "host:443/x"},
		{name: "ns_server scheme", in: "fail ns_server://admin:topsecret@127.0.0.1:8091", mustNot: "topsecret", mustRemain: "127.0.0.1:8091"},
		{name: "ipv6 url", in: "dial https://u:pw@[::1]:9092/x", mustNot: "pw", mustRemain: "[::1]:9092"},
		{name: "escaped quote trailing backslash", in: `msg "http://u:pw@h:80/a\"`, mustNot: "pw", mustRemain: "h:80"},
		{name: "no credentials", in: "connect http://localhost:9092 ok", mustRemain: "http://localhost:9092"},
		{name: "multi-host query secret", in: "dial couchbase://h1,h2:8091?password=secretpw failed", mustNot: "secretpw", mustRemain: "h1,h2:8091"},
		{name: "comma query param secret", in: "get https://host/api?fields=a,b&token=tok123 done", mustNot: "tok123", mustRemain: "fields=a,b"},
		{name: "balanced paren url secret", in: "get https://host/item(1)?token=tok456 done", mustNot: "tok456", mustRemain: "item(1)"},
		{name: "bare separator", in: "weird ://not-a-url here", mustRemain: "://not-a-url"},
		{name: "password with closing bracket", in: "dial [https://user:sec]ret@host:9092/p]", mustNot: "sec]ret", mustRemain: "host:9092/p"},
		{name: "password with closing brace", in: `{"err":"https://user:sec}ret@host:9092/p"}`, mustNot: "sec}ret", mustRemain: "host:9092/p"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := SanitizeURLCredentialsInText(tc.in)
			if tc.mustNot != "" && strings.Contains(got, tc.mustNot) {
				t.Fatalf("secret %q leaked in %q", tc.mustNot, got)
			}
			if tc.mustRemain != "" && !strings.Contains(got, tc.mustRemain) {
				t.Fatalf("expected %q in %q", tc.mustRemain, got)
			}
		})
	}
	if SanitizeURLs(nil) != nil {
		t.Fatal("expected nil for empty SanitizeURLs")
	}
}

func FuzzParseProducerBatchBytes(f *testing.F) {
	for _, seed := range []string{"", "0", "-1", "1mb", "10kb", "1gb", "2gb", "999999999999999999999", "abc"} {
		f.Add(seed)
	}
	f.Fuzz(func(_ *testing.T, input string) {
		_, _ = ParseProducerBatchBytes(input)
	})
}

func FuzzSanitizeURLCredentialsInText(f *testing.F) {
	for _, seed := range []string{
		"http://user:pass@localhost:9092",
		"err (https://a:b,c'd)@h:443/?token=xyz): done",
		"://",
		"ns_server://u:p@[::1]:8091",
		"plain@email.com",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(_ *testing.T, input string) {
		_ = SanitizeURLCredentialsInText(input)
	})
}
