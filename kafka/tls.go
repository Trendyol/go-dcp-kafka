package kafka

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"strings"
	"unicode/utf8"

	"github.com/Trendyol/go-dcp-kafka/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/scram"
)

type tlsContent struct {
	config *tls.Config
	sasl   sasl.Mechanism
}

var (
	pemDashRun   = []byte("---")
	pemBeginWord = []byte("BEGIN")
	pemEndWord   = []byte("END")
)

func resolveScramAlgorithm(name string) (scram.Algorithm, error) {
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "", "SHA512", "SHA-512":
		return scram.SHA512, nil
	case "SHA256", "SHA-256":
		return scram.SHA256, nil
	default:
		return nil, fmt.Errorf("unsupported scram algorithm %q (expected SHA512 or SHA256)", name)
	}
}

func newTLSContentFromConfig(cfg config.Kafka) (*tlsContent, error) {
	if (cfg.ScramUsername != "") != (cfg.ScramPassword != "") {
		return nil, errors.New("scramUsername and scramPassword must both be set or both be empty")
	}

	var mechanism sasl.Mechanism
	if cfg.ScramUsername != "" {
		alg, err := resolveScramAlgorithm(cfg.ScramAlgorithm)
		if err != nil {
			return nil, err
		}
		mechanism, err = scram.Mechanism(alg, cfg.ScramUsername, cfg.ScramPassword)
		if err != nil {
			// xdg-go/scram embeds the raw password in SASLprep errors; return a generic message.
			return nil, errors.New("invalid SCRAM credentials: SASLprep normalization failed")
		}
	}

	caPool, certCount, err := buildCACertPool(cfg.RootCAPath, cfg.InterCAPath, cfg.RootCA, cfg.InterCA)
	if err != nil {
		return nil, err
	}

	skipVerify := cfg.TLS != nil && cfg.TLS.SkipVerify
	if certCount == 0 && !skipVerify {
		err := errors.New("certPool is empty")
		logger.Log.Error("an error occurred while creating tls content", "error", err)
		return nil, err
	}
	if skipVerify {
		logger.Log.Warn("kafka TLS certificate verification is disabled (skipVerify=true)")
	}

	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: skipVerify, //nolint:gosec // Explicitly opt-in via config.Kafka.TLS.SkipVerify with warning logged above.
	}
	if certCount > 0 {
		tlsCfg.RootCAs = caPool
	}

	if cfg.TLS != nil && (len(cfg.TLS.Cert) > 0 || len(cfg.TLS.Key) > 0) {
		if len(cfg.TLS.Cert) == 0 || len(cfg.TLS.Key) == 0 {
			return nil, errors.New("load client cert: both cert and key must be provided")
		}
		cert, err := tls.X509KeyPair(cfg.TLS.Cert, cfg.TLS.Key)
		if err != nil {
			return nil, fmt.Errorf("load client cert: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	return &tlsContent{
		config: tlsCfg,
		sasl:   mechanism,
	}, nil
}

func buildCACertPool(rootCAPath, interCAPath, rootCA, interCA string) (*x509.CertPool, int, error) {
	caPool := x509.NewCertPool()
	total := 0

	sources := []struct {
		label string
		path  string
		raw   string
	}{
		{label: "rootCAPath", path: rootCAPath},
		{label: "interCAPath", path: interCAPath},
		{label: "rootCA", raw: rootCA},
		{label: "interCA", raw: interCA},
	}

	for _, src := range sources {
		var data []byte
		switch {
		case src.path != "":
			expandedPath, expErr := expandEnvStrict(src.path)
			if expErr != nil {
				return nil, 0, fmt.Errorf("read %s: %w", src.label, expErr)
			}
			if !utf8.ValidString(expandedPath) || config.HasControlChar(expandedPath) {
				return nil, 0, fmt.Errorf("read %s: expanded path contains invalid characters", src.label)
			}
			var err error
			data, err = os.ReadFile(expandedPath)
			if err != nil {
				logger.Log.Error("an error occurred while reading CA file", "source", src.label, "error", err)
				return nil, 0, fmt.Errorf("read %s: %w", src.label, err)
			}
		case src.raw != "":
			data = []byte(src.raw)
		default:
			continue
		}

		certs, err := parseCACertificates(data)
		if err != nil {
			return nil, 0, fmt.Errorf("%s: %w", src.label, err)
		}
		for _, cert := range certs {
			caPool.AddCert(cert)
			total++
		}
	}

	return caPool, total, nil
}

func trimPEMLeadingCommentsAndSpace(data []byte) []byte {
	for {
		data = bytes.TrimLeft(data, " \t\r\n")
		if !bytes.HasPrefix(data, []byte("#")) {
			return data
		}
		nl := bytes.IndexByte(data, '\n')
		if nl < 0 {
			return nil
		}
		data = data[nl+1:]
	}
}

func hasMalformedPEMMarker(trimmed []byte) bool {
	upper := bytes.ToUpper(trimmed)
	for i := 0; i < len(upper); {
		rel := bytes.Index(upper[i:], pemDashRun)
		if rel < 0 {
			return false
		}
		j := i + rel + len(pemDashRun)
		for j < len(upper) && (upper[j] == '-' || upper[j] == ' ' || upper[j] == '\t') {
			j++
		}
		if bytes.HasPrefix(upper[j:], pemBeginWord) || bytes.HasPrefix(upper[j:], pemEndWord) {
			return true
		}
		i = j
	}
	return false
}

func expandEnvStrict(raw string) (string, error) {
	var missing string
	expanded := os.Expand(raw, func(name string) string {
		if val, ok := os.LookupEnv(name); ok {
			return val
		}
		if missing == "" {
			missing = name
		}
		return ""
	})
	if missing != "" {
		return "", fmt.Errorf("environment variable %q is not set", missing)
	}
	return expanded, nil
}

func hasMalformedPEMPrefix(prefix []byte) bool {
	for len(prefix) > 0 {
		var line []byte
		if nl := bytes.IndexByte(prefix, '\n'); nl >= 0 {
			line = prefix[:nl]
			prefix = prefix[nl+1:]
		} else {
			line = prefix
			prefix = nil
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 || trimmed[0] == '#' {
			continue
		}
		if hasMalformedPEMMarker(trimmed) {
			return true
		}
	}
	return false
}

func parseCACertificates(pemBytes []byte) ([]*x509.Certificate, error) {
	rest := trimPEMLeadingCommentsAndSpace(pemBytes)
	var certs []*x509.Certificate
	for len(rest) > 0 {
		block, nextRest := pem.Decode(rest)
		if block == nil {
			return nil, errors.New("failed to append CA cert: invalid PEM data")
		}
		// pem.Decode silently skips malformed leading/middle PEM blocks when a valid
		// block follows; reject any non-comment prefix lines containing PEM markers.
		consumed := rest[:len(rest)-len(nextRest)]
		beginHeader := []byte("-----BEGIN " + block.Type + "-----")
		beginIdx := bytes.LastIndex(consumed, beginHeader)
		if beginIdx < 0 || hasMalformedPEMPrefix(consumed[:beginIdx]) {
			return nil, errors.New("failed to append CA cert: malformed PEM block in CA bundle")
		}
		if block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return nil, fmt.Errorf("failed to append CA cert: unexpected PEM block %q", block.Type)
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("failed to append CA cert: %w", err)
		}
		certs = append(certs, cert)
		rest = trimPEMLeadingCommentsAndSpace(nextRest)
	}
	if len(certs) == 0 {
		return nil, errors.New("failed to append CA cert: empty PEM data")
	}
	return certs, nil
}
