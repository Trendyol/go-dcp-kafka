package kafka

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-kafka/config"
)

func generateTestCertAndKeyPEM(t *testing.T, cn string) (certPEM, keyPEM []byte) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

func TestNewTLSContentFromConfig(t *testing.T) {
	rootPEM, rootKeyPEM := generateTestCertAndKeyPEM(t, "test-root")
	interPEM, _ := generateTestCertAndKeyPEM(t, "test-inter")

	dir := t.TempDir()
	rootPath := filepath.Join(dir, "root.pem")
	interPath := filepath.Join(dir, "inter.pem")
	if err := os.WriteFile(rootPath, rootPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(interPath, interPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("valid files with SCRAM SHA512", func(t *testing.T) {
		tc, err := newTLSContentFromConfig(config.Kafka{
			RootCAPath:    rootPath,
			InterCAPath:   interPath,
			ScramUsername: "alice",
			ScramPassword: "secret",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if tc.config.MinVersion != tls.VersionTLS12 || tc.config.RootCAs == nil || tc.sasl == nil {
			t.Fatalf("unexpected tlsContent: %+v", tc)
		}
	})

	t.Run("inline certs with comments, divider, mTLS, and SCRAM SHA256", func(t *testing.T) {
		bundle := "# Leading comment\n--- Trendyol Internal CA ---\n" + string(rootPEM) + "\n# Trailing comment\n"
		tc, err := newTLSContentFromConfig(config.Kafka{
			RootCA:         bundle,
			InterCA:        string(interPEM),
			ScramUsername:  "bob",
			ScramPassword:  "secret",
			ScramAlgorithm: "SHA-256",
			TLS: &config.TLS{
				Cert: rootPEM,
				Key:  rootKeyPEM,
			},
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(tc.config.Certificates) != 1 || tc.sasl == nil {
			t.Fatalf("expected client cert and SASL mechanism")
		}
	})

	t.Run("TLS only without SCRAM", func(t *testing.T) {
		tc, err := newTLSContentFromConfig(config.Kafka{
			RootCA: string(rootPEM),
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if tc.sasl != nil || tc.config.RootCAs == nil {
			t.Fatalf("expected nil SASL and non-nil RootCAs")
		}
	})

	t.Run("skipVerify without CA", func(t *testing.T) {
		tc, err := newTLSContentFromConfig(config.Kafka{
			TLS: &config.TLS{SkipVerify: true},
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !tc.config.InsecureSkipVerify || tc.config.RootCAs != nil {
			t.Fatalf("expected InsecureSkipVerify with nil RootCAs")
		}
	})

	t.Run("errors", func(t *testing.T) {
		cases := []struct {
			name    string
			cfg     config.Kafka
			wantSub string
		}{
			{name: "empty cert pool", cfg: config.Kafka{}, wantSub: "certPool is empty"},
			{name: "unpaired scram", cfg: config.Kafka{ScramUsername: "u", RootCA: string(rootPEM)}, wantSub: "scramUsername"},
			{name: "bad scram alg", cfg: config.Kafka{ScramUsername: "u", ScramPassword: "p", ScramAlgorithm: "BAD", RootCA: string(rootPEM)}, wantSub: "unsupported scram"},
			{name: "missing root file", cfg: config.Kafka{RootCAPath: filepath.Join(dir, "missing.pem")}, wantSub: "read rootCAPath"},
			{name: "invalid PEM", cfg: config.Kafka{RootCA: "not-a-pem"}, wantSub: "invalid PEM"},
			{name: "comment only PEM", cfg: config.Kafka{RootCA: "# just comment"}, wantSub: "empty PEM"},
			{name: "non-certificate block", cfg: config.Kafka{RootCA: string(rootKeyPEM)}, wantSub: "unexpected PEM block"},
			{name: "malformed leading PEM marker", cfg: config.Kafka{RootCA: "----BEGIN CERTIFICATE----\nbad\n" + string(rootPEM)}, wantSub: "malformed PEM"},
			{name: "corrupt DER certificate", cfg: config.Kafka{RootCA: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("bad")}))}, wantSub: "failed to append CA cert"},
			{name: "unpaired mTLS cert", cfg: config.Kafka{RootCA: string(rootPEM), TLS: &config.TLS{Cert: rootPEM}}, wantSub: "both cert and key"},
			{name: "bad mTLS key pair", cfg: config.Kafka{RootCA: string(rootPEM), TLS: &config.TLS{Cert: rootPEM, Key: []byte("bad")}}, wantSub: "load client cert"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := newTLSContentFromConfig(tc.cfg)
				if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
					t.Fatalf("expected error containing %q, got %v", tc.wantSub, err)
				}
			})
		}
	})
}

func FuzzParseCACertificates(f *testing.F) {
	f.Add([]byte("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"))
	f.Add([]byte("# comment\n--- BEGIN ---\n"))
	f.Add([]byte(""))
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = parseCACertificates(data)
	})
}

func TestScramPasswordNotLeakedOnSASLprepErrorAndEnvExpandCAPath(t *testing.T) {
	rootPEM, _ := generateTestCertAndKeyPEM(t, "env-root")
	dir := t.TempDir()
	path := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(path, rootPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_CA_DIR", dir)

	tc, err := newTLSContentFromConfig(config.Kafka{
		RootCAPath: "$TEST_CA_DIR/ca.pem",
	})
	if err != nil || tc.config.RootCAs == nil {
		t.Fatalf("expected strict env expansion on RootCAPath to succeed, got err=%v", err)
	}

	if _, err := newTLSContentFromConfig(config.Kafka{
		RootCAPath: "${GO_DCP_KAFKA_UNSET_CA_DIR}/ca.pem",
	}); err == nil || !strings.Contains(err.Error(), "is not set") {
		t.Fatalf("expected unset env var error for RootCAPath, got %v", err)
	}
	if _, err := newTLSContentFromConfig(config.Kafka{
		RootCA:      string(rootPEM),
		InterCAPath: "$GO_DCP_KAFKA_UNSET_INTER_DIR/inter.pem",
	}); err == nil || !strings.Contains(err.Error(), "is not set") {
		t.Fatalf("expected unset env var error for InterCAPath, got %v", err)
	}

	const secretWithNewline = "TOPSECRET_PASS_999\n"
	_, err = newTLSContentFromConfig(config.Kafka{
		RootCA:        string(rootPEM),
		ScramUsername: "alice",
		ScramPassword: secretWithNewline,
	})
	if err == nil {
		t.Fatal("expected SASLprep error for password with trailing newline")
	}
	if strings.Contains(err.Error(), "TOPSECRET_PASS_999") {
		t.Fatalf("plaintext SCRAM password leaked in error: %v", err)
	}
}
