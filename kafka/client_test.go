package kafka

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-kafka/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/protocol"
	"github.com/segmentio/kafka-go/protocol/createtopics"
	"github.com/segmentio/kafka-go/protocol/describeconfigs"
	"github.com/segmentio/kafka-go/protocol/listoffsets"
	"github.com/segmentio/kafka-go/protocol/metadata"
)

type roundTripFunc func(ctx context.Context, addr net.Addr, msg protocol.Message) (protocol.Message, error)

func (f roundTripFunc) RoundTrip(ctx context.Context, addr net.Addr, msg protocol.Message) (protocol.Message, error) {
	return f(ctx, addr, msg)
}

func newTestClientWithRoundTrip(fn roundTripFunc) *client {
	addr := kafka.TCP("localhost:9092")
	cfg := &config.Connector{
		Kafka: config.Kafka{
			Brokers:      []string{"localhost:9092"},
			ReadTimeout:  2 * time.Second,
			WriteTimeout: 3 * time.Second,
		},
	}
	return &client{
		addr:   addr,
		config: cfg,
		kafkaClient: &kafka.Client{
			Addr:      addr,
			Transport: fn,
		},
	}
}

func TestProducer(t *testing.T) {
	var logBuf bytes.Buffer
	orig := logger.Log
	logger.Set(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { logger.Log = orig })

	mockConfig := config.Connector{
		Kafka: config.Kafka{
			Brokers:                []string{"localhost:9092"},
			ProducerBatchSize:      10,
			ProducerMaxAttempts:    5,
			ReadTimeout:            time.Second,
			WriteTimeout:           time.Second,
			RequiredAcks:           1,
			AllowAutoTopicCreation: true,
		},
	}

	c := &client{config: &mockConfig}

	completionHandler := func(messages []kafka.Message, err error) {
		if err != nil {
			logger.Log.Error("message produce failed", "error", err)
			return
		}
		for _, msg := range messages {
			logger.Log.Debug("message produce success", "message", msg.WriterData)
		}
	}

	writer := c.Producer(completionHandler)
	t.Cleanup(func() { _ = writer.Close() })

	t.Run("Completion callback should log success message", func(t *testing.T) {
		logBuf.Reset()
		writer.Completion([]kafka.Message{{WriterData: "message 1"}}, nil)
		got := logBuf.String()
		if !strings.Contains(got, "message produce success") || !strings.Contains(got, "message 1") {
			t.Errorf("Expected debug log with success and message 1, got: %s", got)
		}
	})

	t.Run("Completion callback should log error message", func(t *testing.T) {
		logBuf.Reset()
		writer.Completion(nil, errors.New("some error occurred"))
		got := logBuf.String()
		if !strings.Contains(got, "message produce failed") || !strings.Contains(got, "some error occurred") {
			t.Errorf("Expected error log with failure and error detail, got: %s", got)
		}
	})
}

func TestNewClientAndClose(t *testing.T) {
	if _, err := NewClientWithError(nil); err == nil {
		t.Fatal("expected error for nil config")
	}
	if _, err := NewClientWithError(&config.Connector{}); err == nil {
		t.Fatal("expected error for empty brokers")
	}
	if _, err := NewClientWithError(&config.Connector{
		Kafka: config.Kafka{Brokers: []string{"localhost:9092"}, SecureConnection: true},
	}); err == nil {
		t.Fatal("expected error for empty certPool")
	}

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected NewClient panic on invalid config")
			}
		}()
		NewClient(nil)
	}()

	rootPEM, _ := generateTestCertAndKeyPEM(t, "client-root")
	cl := NewClient(&config.Connector{
		Kafka: config.Kafka{
			Brokers:          []string{"localhost:9092"},
			SecureConnection: true,
			RootCA:           string(rootPEM),
		},
	})
	reader := cl.Consumer("events", 0, kafka.FirstOffset)
	if reader == nil {
		t.Fatal("expected non-nil reader")
	}
	_ = reader.Close()
	if closer, ok := cl.(io.Closer); !ok || closer.Close() != nil {
		t.Fatal("expected client to implement io.Closer cleanly")
	}
	var nilClient *client
	if err := nilClient.Close(); err != nil {
		t.Fatalf("nil Close failed: %v", err)
	}
	if nilClient.adminTimeout() != defaultAdminTimeout {
		t.Fatalf("expected default admin timeout")
	}
}

func TestGetEndOffsetsMergesFirstAndLast(t *testing.T) {
	calls := 0
	c := newTestClientWithRoundTrip(func(ctx context.Context, _ net.Addr, msg protocol.Message) (protocol.Message, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("expected request context deadline")
		}
		req, ok := msg.(*listoffsets.Request)
		if !ok {
			t.Fatalf("unexpected message %T", msg)
		}
		calls++
		ts := req.Topics[0].Partitions[0].Timestamp
		var offset int64
		if ts == kafka.FirstOffset {
			offset = 10
		} else {
			offset = 25
		}
		// Simulate real Kafka v1+ broker returning Timestamp = -1 for both FirstOffset and LastOffset.
		return &listoffsets.Response{
			Topics: []listoffsets.ResponseTopic{{
				Topic: "cp",
				Partitions: []listoffsets.ResponsePartition{{
					Partition: 0,
					Timestamp: -1,
					Offset:    offset,
				}},
			}},
		}, nil
	})

	empty, err := c.GetEndOffsets("cp", nil)
	if err != nil || empty != nil {
		t.Fatalf("expected nil, nil for empty partitions, got %v, %v", empty, err)
	}

	offsets, err := c.GetEndOffsets("cp", []int{0})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if calls != 2 || len(offsets) != 1 || offsets[0].FirstOffset != 10 || offsets[0].LastOffset != 25 {
		t.Fatalf("unexpected offsets (calls=%d): %+v", calls, offsets)
	}

	cErr := newTestClientWithRoundTrip(func(_ context.Context, _ net.Addr, _ protocol.Message) (protocol.Message, error) {
		return &listoffsets.Response{
			Topics: []listoffsets.ResponseTopic{{
				Topic: "cp",
				Partitions: []listoffsets.ResponsePartition{{
					Partition: 0,
					ErrorCode: int16(kafka.UnknownTopicOrPartition),
				}},
			}},
		}, nil
	})
	if _, err := cErr.GetEndOffsets("cp", []int{0}); !errors.Is(err, kafka.UnknownTopicOrPartition) {
		t.Fatalf("expected UnknownTopicOrPartition, got %v", err)
	}
}

func TestCheckTopicIsCompacted(t *testing.T) {
	if err := newTestClientWithRoundTrip(nil).CheckTopicIsCompacted(" "); err == nil {
		t.Fatal("expected error for empty topic")
	}

	for _, tc := range []struct {
		policy  string
		errCode int16
		wantErr bool
	}{
		{policy: "compact"},
		{policy: "compact,delete"},
		{policy: "delete, compact"},
		{policy: "delete", wantErr: true},
		{policy: "", wantErr: true},
		{policy: "compact", errCode: int16(kafka.UnknownTopicOrPartition), wantErr: true},
	} {
		c := newTestClientWithRoundTrip(func(_ context.Context, _ net.Addr, _ protocol.Message) (protocol.Message, error) {
			return &describeconfigs.Response{
				Resources: []describeconfigs.ResponseResource{{
					ResourceType: int8(kafka.ResourceTypeTopic),
					ResourceName: "cp",
					ErrorCode:    tc.errCode,
					ConfigEntries: []describeconfigs.ResponseConfigEntry{{
						ConfigName:  cleanupPolicyConfigName,
						ConfigValue: tc.policy,
					}},
				}},
			}, nil
		})
		err := c.CheckTopicIsCompacted("cp")
		if (err != nil) != tc.wantErr {
			t.Fatalf("policy=%q errCode=%d: got err=%v wantErr=%v", tc.policy, tc.errCode, err, tc.wantErr)
		}
	}
}

func TestGetPartitionsAndCheckTopics(t *testing.T) {
	if _, err := newTestClientWithRoundTrip(nil).GetPartitions(""); err == nil {
		t.Fatal("expected error for empty topic")
	}
	if err := newTestClientWithRoundTrip(nil).CheckTopics(nil); err != nil {
		t.Fatalf("empty CheckTopics should succeed: %v", err)
	}
	if err := newTestClientWithRoundTrip(nil).CheckTopics([]string{" "}); err == nil {
		t.Fatal("expected error for whitespace topic")
	}

	var requestedTopics []string
	c := newTestClientWithRoundTrip(func(_ context.Context, _ net.Addr, msg protocol.Message) (protocol.Message, error) {
		req := msg.(*metadata.Request)
		requestedTopics = req.TopicNames
		return &metadata.Response{
			Topics: []metadata.ResponseTopic{
				{
					Name: "t1",
					Partitions: []metadata.ResponsePartition{
						{PartitionIndex: 0},
						{PartitionIndex: 1},
					},
				},
				{
					Name:      "t-err",
					ErrorCode: int16(kafka.UnknownTopicOrPartition),
				},
			},
		}, nil
	})

	parts, err := c.GetPartitions("t1")
	if err != nil || len(parts) != 2 || parts[0] != 0 || parts[1] != 1 {
		t.Fatalf("unexpected partitions: %v err=%v", parts, err)
	}
	if _, err := c.GetPartitions("t-err"); !errors.Is(err, kafka.UnknownTopicOrPartition) {
		t.Fatalf("expected UnknownTopicOrPartition, got %v", err)
	}
	if _, err := c.GetPartitions("missing"); !errors.Is(err, kafka.UnknownTopicOrPartition) {
		t.Fatalf("expected UnknownTopicOrPartition for missing, got %v", err)
	}

	if err := c.CheckTopics([]string{"t1", "t1"}); err != nil {
		t.Fatalf("unexpected CheckTopics error: %v", err)
	}
	if len(requestedTopics) != 1 {
		t.Fatalf("expected deduplicated topics, got %v", requestedTopics)
	}
	if err := c.CheckTopics([]string{"t1", "t-err"}); !errors.Is(err, kafka.UnknownTopicOrPartition) {
		t.Fatalf("expected error for t-err, got %v", err)
	}
	if err := c.CheckTopics([]string{"t1", "missing"}); !errors.Is(err, kafka.UnknownTopicOrPartition) {
		t.Fatalf("expected error for missing topic, got %v", err)
	}
}

func TestCreateCompactedTopic(t *testing.T) {
	if err := newTestClientWithRoundTrip(nil).CreateCompactedTopic("", 1, 1); err == nil {
		t.Fatal("expected error for empty topic")
	}
	if err := newTestClientWithRoundTrip(nil).CreateCompactedTopic("cp", 0, 1); err == nil {
		t.Fatal("expected error for non-positive partition")
	}
	if err := newTestClientWithRoundTrip(nil).CreateCompactedTopic("cp", 1, 0); err == nil {
		t.Fatal("expected error for non-positive replicationFactor")
	}

	for _, tc := range []struct {
		rf         int
		wantMinISR string
	}{
		{rf: 1, wantMinISR: "1"},
		{rf: 2, wantMinISR: "2"},
		{rf: 3, wantMinISR: "2"},
	} {
		var gotMinISR string
		c := newTestClientWithRoundTrip(func(_ context.Context, _ net.Addr, msg protocol.Message) (protocol.Message, error) {
			req := msg.(*createtopics.Request)
			for _, cfg := range req.Topics[0].Configs {
				if cfg.Name == "min.insync.replicas" {
					gotMinISR = cfg.Value
				}
			}
			return &createtopics.Response{
				Topics: []createtopics.ResponseTopic{{Name: "cp"}},
			}, nil
		})
		if err := c.CreateCompactedTopic("cp", 4, tc.rf); err != nil {
			t.Fatalf("rf=%d unexpected err: %v", tc.rf, err)
		}
		if gotMinISR != tc.wantMinISR {
			t.Fatalf("rf=%d: want min.insync.replicas=%s, got %s", tc.rf, tc.wantMinISR, gotMinISR)
		}
	}

	cExists := newTestClientWithRoundTrip(func(_ context.Context, _ net.Addr, _ protocol.Message) (protocol.Message, error) {
		return &createtopics.Response{
			Topics: []createtopics.ResponseTopic{{
				Name:      "cp",
				ErrorCode: int16(kafka.TopicAlreadyExists),
			}},
		}, nil
	})
	if err := cExists.CreateCompactedTopic("cp", 1, 1); !errors.Is(err, kafka.TopicAlreadyExists) {
		t.Fatalf("expected TopicAlreadyExists unwrap, got %v", err)
	}
}

func TestGetEndOffsetsRetriesTransientLeaderErrors(t *testing.T) {
	attempts := 0
	c := newTestClientWithRoundTrip(func(_ context.Context, _ net.Addr, msg protocol.Message) (protocol.Message, error) {
		req := msg.(*listoffsets.Request)
		attempts++
		if attempts <= 2 {
			return &listoffsets.Response{
				Topics: []listoffsets.ResponseTopic{{
					Topic: "cp",
					Partitions: []listoffsets.ResponsePartition{{
						Partition: 0,
						ErrorCode: int16(kafka.NotLeaderForPartition),
					}},
				}},
			}, nil
		}
		offset := int64(5)
		if req.Topics[0].Partitions[0].Timestamp == kafka.FirstOffset {
			offset = 0
		}
		return &listoffsets.Response{
			Topics: []listoffsets.ResponseTopic{{
				Topic: "cp",
				Partitions: []listoffsets.ResponsePartition{{
					Partition: 0,
					Timestamp: -1,
					Offset:    offset,
				}},
			}},
		}, nil
	})

	offsets, err := c.GetEndOffsets("cp", []int{0})
	if err != nil {
		t.Fatalf("expected retry to recover from NotLeaderForPartition, got: %v", err)
	}
	if len(offsets) != 1 || offsets[0].FirstOffset != 0 || offsets[0].LastOffset != 5 || attempts != 4 {
		t.Fatalf("unexpected offsets/attempts (%d): %+v", attempts, offsets)
	}

	// Non-transient error stops immediately without retrying.
	nonTransAttempts := 0
	cFail := newTestClientWithRoundTrip(func(_ context.Context, _ net.Addr, _ protocol.Message) (protocol.Message, error) {
		nonTransAttempts++
		return &listoffsets.Response{
			Topics: []listoffsets.ResponseTopic{{
				Topic: "cp",
				Partitions: []listoffsets.ResponsePartition{{
					Partition: 0,
					ErrorCode: int16(kafka.TopicAuthorizationFailed),
				}},
			}},
		}, nil
	})
	if _, err := cFail.GetEndOffsets("cp", []int{0}); err == nil || nonTransAttempts != 1 {
		t.Fatalf("expected immediate failure without retry, attempts=%d err=%v", nonTransAttempts, err)
	}

	// Context cancellation aborts transient backoff wait promptly.
	ctxCancel, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	cTrans := newTestClientWithRoundTrip(func(_ context.Context, _ net.Addr, _ protocol.Message) (protocol.Message, error) {
		return &listoffsets.Response{
			Topics: []listoffsets.ResponseTopic{{
				Topic: "cp",
				Partitions: []listoffsets.ResponsePartition{{
					Partition: 0,
					ErrorCode: int16(kafka.LeaderNotAvailable),
				}},
			}},
		}, nil
	})
	if _, err := cTrans.GetEndOffsetsContext(ctxCancel, "cp", []int{0}); err == nil {
		t.Fatal("expected error when context expires during transient offset retry")
	}

	// adminContext preserves an existing context deadline.
	deadCtx, deadCancel := context.WithTimeout(context.Background(), 42*time.Millisecond)
	defer deadCancel()
	wantDead, _ := deadCtx.Deadline()
	gotDeadCtx, gotDeadCancel := c.adminContext(deadCtx)
	defer gotDeadCancel()
	if gotDead, _ := gotDeadCtx.Deadline(); !gotDead.Equal(wantDead) {
		t.Fatalf("expected adminContext to preserve caller deadline")
	}
}
