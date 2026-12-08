package metadata

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gKafka "github.com/Trendyol/go-dcp-kafka/kafka"
	"github.com/Trendyol/go-dcp/models"
	"github.com/segmentio/kafka-go"
)

type fakeMetadataClient struct {
	gKafka.Client
	partitions    []int
	partitionsErr error
	endOffsets    []kafka.PartitionOffsets
	endOffsetsErr error
	createErr     error
	compactedErr  error
	compactedErrs []error
	compactedIdx  int
	createdPart   int
	createdRF     int
	createdTopic  string
}

func (f *fakeMetadataClient) GetPartitions(_ string) ([]int, error) {
	return f.partitions, f.partitionsErr
}

func (f *fakeMetadataClient) GetEndOffsets(_ string, _ []int) ([]kafka.PartitionOffsets, error) {
	return f.endOffsets, f.endOffsetsErr
}

func (f *fakeMetadataClient) CreateCompactedTopic(topic string, partition int, replicationFactor int) error {
	f.createdTopic = topic
	f.createdPart = partition
	f.createdRF = replicationFactor
	return f.createErr
}

func (f *fakeMetadataClient) CheckTopicIsCompacted(_ string) error {
	if f.compactedIdx < len(f.compactedErrs) {
		err := f.compactedErrs[f.compactedIdx]
		f.compactedIdx++
		return err
	}
	return f.compactedErr
}

func (f *fakeMetadataClient) Producer(_ func(messages []kafka.Message, err error)) *kafka.Writer {
	return &kafka.Writer{Addr: kafka.TCP("127.0.0.1:1")}
}

type fakeTopicWriter struct {
	mu     sync.Mutex
	msgs   []kafka.Message
	err    error
	closed atomic.Int32
}

func (f *fakeTopicWriter) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.msgs = append(f.msgs, msgs...)
	return nil
}

func (f *fakeTopicWriter) Close() error {
	f.closed.Add(1)
	return nil
}

type fakeTopicReader struct {
	msgs   []kafka.Message
	idx    int
	err    error
	closed *atomic.Int32
}

func (f *fakeTopicReader) ReadMessage(ctx context.Context) (kafka.Message, error) {
	if err := ctx.Err(); err != nil {
		return kafka.Message{}, err
	}
	if f.err != nil {
		return kafka.Message{}, f.err
	}
	if f.idx >= len(f.msgs) {
		return kafka.Message{}, io.EOF
	}
	m := f.msgs[f.idx]
	f.idx++
	return m, nil
}

func (f *fakeTopicReader) Close() error {
	if f.closed != nil {
		f.closed.Add(1)
	}
	return nil
}

func sampleCheckpoint(seq uint64, vbUUID uint64, bucketUUID string) *models.CheckpointDocument {
	return &models.CheckpointDocument{
		Checkpoint: &models.CheckpointDocumentCheckpoint{
			VbUUID: vbUUID,
			SeqNo:  seq,
			Snapshot: &models.CheckpointDocumentSnapshot{
				StartSeqNo: seq,
				EndSeqNo:   seq + 10,
			},
		},
		BucketUUID: bucketUUID,
	}
}

func TestNewKafkaMetadataValidation(t *testing.T) {
	cl := &fakeMetadataClient{}
	cases := []struct {
		name  string
		cl    gKafka.Client
		cfg   map[string]string
		group string
	}{
		{"nil client", nil, map[string]string{"topic": "cp"}, "g"},
		{"empty group", cl, map[string]string{"topic": "cp"}, " "},
		{"group with dot", cl, map[string]string{"topic": "cp"}, "a.b"},
		{"missing topic", cl, map[string]string{}, "g"},
		{"empty topic", cl, map[string]string{"topic": "  "}, "g"},
		{"non-numeric partition", cl, map[string]string{"topic": "cp", "partition": "abc"}, "g"},
		{"zero partition", cl, map[string]string{"topic": "cp", "partition": "0"}, "g"},
		{"negative partition", cl, map[string]string{"topic": "cp", "partition": "-2"}, "g"},
		{"non-numeric rf", cl, map[string]string{"topic": "cp", "replicationFactor": "x"}, "g"},
		{"zero rf", cl, map[string]string{"topic": "cp", "replicationFactor": "0"}, "g"},
		{"negative rf", cl, map[string]string{"topic": "cp", "replicationFactor": "-1"}, "g"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewKafkaMetadataWithError(tc.cl, tc.cfg, tc.group); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected NewKafkaMetadata panic on invalid config")
			}
		}()
		NewKafkaMetadata(cl, map[string]string{}, "g")
	}()

	// Existing compacted topic skips CreateCompactedTopic altogether.
	cl.createdTopic = ""
	cl.createErr = errors.New("must not be called when topic already exists")
	md, err := NewKafkaMetadataWithError(cl, map[string]string{"topic": "cp"}, "my-group")
	if err != nil {
		t.Fatalf("unexpected error for existing compacted topic: %v", err)
	}
	if cl.createdTopic != "" {
		t.Fatalf("expected CreateCompactedTopic to be skipped, got %q", cl.createdTopic)
	}
	if err := md.(io.Closer).Close(); err != nil {
		t.Fatal(err)
	}

	// Missing topic + readOnly=true returns UnknownTopicOrPartition without creating.
	cl.compactedErr = kafka.UnknownTopicOrPartition
	if _, err := NewKafkaMetadataWithOptions(cl, map[string]string{"topic": "cp"}, "my-group", true); !errors.Is(err, kafka.UnknownTopicOrPartition) {
		t.Fatalf("expected UnknownTopicOrPartition in readOnly mode, got %v", err)
	}
	if cl.createdTopic != "" {
		t.Fatalf("expected no CreateCompactedTopic in readOnly mode, got %q", cl.createdTopic)
	}

	// TopicAlreadyExists race after UnknownTopicOrPartition is tolerated; default partition=25 and rf=3.
	clRace := &fakeMetadataClient{
		compactedErrs: []error{kafka.UnknownTopicOrPartition, nil},
		createErr:     kafka.TopicAlreadyExists,
	}
	md, err = NewKafkaMetadataWithError(clRace, map[string]string{"topic": "cp"}, "my-group")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if clRace.createdPart != 25 || clRace.createdRF != 3 {
		t.Fatalf("expected default 25/3, got %d/%d", clRace.createdPart, clRace.createdRF)
	}
	if err := md.(io.Closer).Close(); err != nil {
		t.Fatal(err)
	}

	// Non-TopicAlreadyExists error fails when topic is missing.
	cl.compactedErr = kafka.UnknownTopicOrPartition
	cl.createErr = errors.New("broker down")
	if _, err := NewKafkaMetadataWithError(cl, map[string]string{"topic": "cp"}, "my-group"); err == nil {
		t.Fatal("expected create error")
	}

	// Non-compacted topic fails without attempting CreateCompactedTopic.
	cl.createdTopic = ""
	cl.createErr = nil
	cl.compactedErr = errors.New("not compacted")
	if _, err := NewKafkaMetadataWithError(cl, map[string]string{"topic": "cp"}, "my-group"); err == nil {
		t.Fatal("expected compacted check error")
	}
	if cl.createdTopic != "" {
		t.Fatalf("expected no CreateCompactedTopic on non-compacted error, got %q", cl.createdTopic)
	}
}

func TestKafkaMetadataSaveLoadClearAndGroupIsolation(t *testing.T) {
	for _, groupName := range []string{"simple-group", "ns:group:with:colons"} {
		t.Run(groupName, func(t *testing.T) {
			fw := &fakeTopicWriter{}
			var createdReaders, closedReaders atomic.Int32
			var recordedStartOffsets []int64
			var startMu sync.Mutex

			doc1, _ := json.Marshal(sampleCheckpoint(42, 99, "bucket-1"))
			doc2, _ := json.Marshal(sampleCheckpoint(100, 101, "bucket-1"))
			otherDoc, _ := json.Marshal(sampleCheckpoint(999, 888, "bucket-1"))

			key1, _ := formatCheckpointID(1, groupName)
			key2, _ := formatCheckpointID(2, groupName)
			keyCleared, _ := formatCheckpointID(3, groupName)
			keyCorrupt, _ := formatCheckpointID(4, groupName)
			keyOtherGroup, _ := formatCheckpointID(1, "other-group")

			partMsgs := map[int][]kafka.Message{
				0: {
					{Partition: 0, Offset: 0, Key: keyOtherGroup, Value: otherDoc},
					{Partition: 0, Offset: 1, Key: key1, Value: doc1},
					{Partition: 0, Offset: 2, Key: keyCleared, Value: doc2},
					{Partition: 0, Offset: 3, Key: keyCleared, Value: nil}, // tombstone clears vb 3
					{Partition: 0, Offset: 4, Key: []byte("unrelated-key"), Value: []byte("{}")},
				},
				1: {
					{Partition: 1, Offset: 5, Key: key2, Value: doc2},
					{Partition: 1, Offset: 6, Key: keyCorrupt, Value: []byte("{invalid-json")},
					{Partition: 1, Offset: 7, Key: keyCorrupt, Value: []byte("null")},
				},
			}

			cl := &fakeMetadataClient{
				partitions: []int{0, 1, 2, 3},
				endOffsets: []kafka.PartitionOffsets{
					{Partition: 0, FirstOffset: -1, LastOffset: 5}, // legacy -1 -> falls back to kafka.FirstOffset
					{Partition: 1, FirstOffset: 5, LastOffset: 8},
					{Partition: 2, FirstOffset: -1, LastOffset: 0}, // empty -> skipped without creating reader
					{Partition: 3, FirstOffset: 7, LastOffset: 7},  // compacted empty -> skipped without creating reader
				},
			}

			km := &kafkaMetadata{
				kafkaClient: cl,
				writer:      fw,
				topic:       "cp-topic",
				groupName:   groupName,
				readerFactory: func(_ string, partition int, startOffset int64) topicMessageReader {
					createdReaders.Add(1)
					startMu.Lock()
					recordedStartOffsets = append(recordedStartOffsets, startOffset)
					startMu.Unlock()
					return &fakeTopicReader{msgs: partMsgs[partition], closed: &closedReaders}
				},
			}

			if !km.SupportsDirtyOnlySave() {
				t.Fatal("expected SupportsDirtyOnlySave == true")
			}

			state, exist, err := km.Load([]uint16{0, 1, 2, 3, 4}, "bucket-1")
			if err != nil {
				t.Fatalf("Load failed: %v", err)
			}
			if !exist {
				t.Fatal("expected exist=true")
			}
			if createdReaders.Load() != 2 || closedReaders.Load() != 2 {
				t.Fatalf("expected 2 created/closed readers (empty skipped), got %d/%d", createdReaders.Load(), closedReaders.Load())
			}

			got1, _ := state.Load(1)
			if got1.Checkpoint.SeqNo != 42 {
				t.Fatalf("expected vb1 seq 42 (not overwritten by other-group 999), got %d", got1.Checkpoint.SeqNo)
			}
			got2, _ := state.Load(2)
			if got2.Checkpoint.SeqNo != 100 {
				t.Fatalf("expected vb2 seq 100, got %d", got2.Checkpoint.SeqNo)
			}
			got3, _ := state.Load(3)
			if got3.Checkpoint.SeqNo != 0 {
				t.Fatalf("expected tombstoned vb3 reset to 0, got %d", got3.Checkpoint.SeqNo)
			}
			got4, _ := state.Load(4)
			if got4.Checkpoint.SeqNo != 0 {
				t.Fatalf("expected corrupt vb4 reset to 0, got %d", got4.Checkpoint.SeqNo)
			}

			// Save skips clean/nil entries and skips write when empty.
			if err := km.Save(map[uint16]*models.CheckpointDocument{1: sampleCheckpoint(10, 1, "b")}, map[uint16]bool{}, "b"); err != nil {
				t.Fatal(err)
			}
			if len(fw.msgs) != 0 {
				t.Fatalf("expected 0 writes when no dirty offsets")
			}

			if err := km.SaveResetContext(
				context.Background(),
				map[uint16]*models.CheckpointDocument{
					1: sampleCheckpoint(55, 7, "b"),
					2: sampleCheckpoint(66, 8, "b"),
					3: nil,
				},
				map[uint16]bool{1: true, 3: true},
				"b",
			); err != nil {
				t.Fatal(err)
			}
			if len(fw.msgs) != 1 || string(fw.msgs[0].Key) != string(key1) {
				t.Fatalf("expected 1 dirty message for vb1, got %+v", fw.msgs)
			}

			// Clear writes nil-value tombstones; empty Clear is a no-op.
			fw.msgs = nil
			if err := km.Clear(nil); err != nil {
				t.Fatal(err)
			}
			if err := km.Clear([]uint16{1, 2}); err != nil {
				t.Fatal(err)
			}
			if len(fw.msgs) != 2 || fw.msgs[0].Value != nil || fw.msgs[1].Value != nil {
				t.Fatalf("expected 2 tombstone messages, got %+v", fw.msgs)
			}

			// Close is idempotent.
			_ = km.Close()
			_ = km.Close()
			if fw.closed.Load() != 1 {
				t.Fatalf("expected single writer close, got %d", fw.closed.Load())
			}
		})
	}
}

func TestKafkaMetadataLoadErrors(t *testing.T) {
	cl := &fakeMetadataClient{
		partitions: []int{0},
		endOffsets: []kafka.PartitionOffsets{{Partition: 0, FirstOffset: 0, LastOffset: 3}},
	}
	km := &kafkaMetadata{
		kafkaClient: cl,
		topic:       "cp",
		groupName:   "g",
		readerFactory: func(_ string, _ int, _ int64) topicMessageReader {
			return &fakeTopicReader{err: errors.New("read failed")}
		},
	}
	if _, _, err := km.Load([]uint16{0}, "b"); err == nil {
		t.Fatal("expected read error to propagate instead of returning partial state")
	}

	cl.endOffsets = []kafka.PartitionOffsets{{Partition: 0, Error: kafka.UnknownTopicOrPartition}}
	if _, _, err := km.Load([]uint16{0}, "b"); !errors.Is(err, kafka.UnknownTopicOrPartition) {
		t.Fatalf("expected partition error, got %v", err)
	}

	// Nil writer error on Save and Clear.
	if err := km.Save(map[uint16]*models.CheckpointDocument{0: sampleCheckpoint(1, 1, "b")}, map[uint16]bool{0: true}, "b"); err == nil {
		t.Fatal("expected error for nil writer on Save")
	}
	if err := km.Clear([]uint16{0}); err == nil {
		t.Fatal("expected error for nil writer on Clear")
	}

	// All tombstones -> exist == false.
	key0, _ := formatCheckpointID(0, "g")
	cl.endOffsets = []kafka.PartitionOffsets{{Partition: 0, FirstOffset: 0, LastOffset: 1}}
	km.readerFactory = func(_ string, _ int, _ int64) topicMessageReader {
		return &fakeTopicReader{msgs: []kafka.Message{{Offset: 0, Key: key0, Value: nil}}}
	}
	_, exist, err := km.Load([]uint16{0}, "b")
	if err != nil || exist {
		t.Fatalf("expected exist=false after tombstone only, got exist=%v err=%v", exist, err)
	}
}

func TestKafkaMetadataRequestedVBucketsOnlyCorruptedAndCrossPartition(t *testing.T) {
	// Key-affine writer pins balancer, RequireAll, and disables auto topic creation.
	rrClient := &roundRobinClient{}
	w := newKeyAffineWriter(rrClient, &kafka.Hash{}).(*kafka.Writer)
	if _, ok := w.Balancer.(*kafka.Hash); !ok {
		t.Fatalf("expected RoundRobin overridden to *kafka.Hash, got %T", w.Balancer)
	}
	if w.AllowAutoTopicCreation || w.RequiredAcks != kafka.RequireAll {
		t.Fatalf("expected AllowAutoTopicCreation=false and RequireAll, got auto=%v acks=%v", w.AllowAutoTopicCreation, w.RequiredAcks)
	}
	_ = w.Close()

	wMurmur := newKeyAffineWriter(rrClient, kafka.Murmur2Balancer{}).(*kafka.Writer)
	if _, ok := wMurmur.Balancer.(kafka.Murmur2Balancer); !ok {
		t.Fatalf("expected kafka.Murmur2Balancer, got %T", wMurmur.Balancer)
	}
	_ = wMurmur.Close()

	// Empty vbIDs short-circuits without calling Kafka.
	kmEmpty := &kafkaMetadata{topic: "cp", groupName: "g"}
	st, exist, err := kmEmpty.Load(nil, "b")
	if err != nil || exist || st == nil {
		t.Fatalf("expected empty load without error, got exist=%v err=%v", exist, err)
	}

	now := time.Now().UTC()
	docOld, _ := json.Marshal(sampleCheckpoint(10, 1, "b"))
	docNew, _ := json.Marshal(sampleCheckpoint(20, 1, "b"))
	docUnreq, _ := json.Marshal(sampleCheckpoint(99, 1, "b"))
	k1, _ := formatCheckpointID(1, "g")
	k2, _ := formatCheckpointID(2, "g")
	k9, _ := formatCheckpointID(9, "g")
	kCorrupt, _ := formatCheckpointID(3, "g")

	km := &kafkaMetadata{
		kafkaClient: &fakeMetadataClient{
			partitions: []int{0, 1},
			endOffsets: []kafka.PartitionOffsets{
				{Partition: 0, FirstOffset: 0, LastOffset: 3},
				{Partition: 1, FirstOffset: 0, LastOffset: 2},
			},
		},
		topic:     "cp",
		groupName: "g",
		readerFactory: func(_ string, partition int, _ int64) topicMessageReader {
			if partition == 0 {
				return &fakeTopicReader{msgs: []kafka.Message{
					{Partition: 0, Offset: 0, Time: now.Add(-time.Minute), Key: k1, Value: docOld},
					{Partition: 0, Offset: 1, Time: now, Key: k9, Value: docUnreq}, // unrequested vb 9!
					{Partition: 0, Offset: 2, Time: now, Key: kCorrupt, Value: []byte("{broken")},
				}}
			}
			return &fakeTopicReader{msgs: []kafka.Message{
				{Partition: 1, Offset: 0, Time: now, Key: k1, Value: docNew}, // newer cross-partition record wins
				{Partition: 1, Offset: 1, Time: now, Key: k2, Value: nil},    // tombstone
			}}
		},
	}

	// Only request vb 3 (corrupted): exist must be false, vb 9 & vb 1 must NOT be in state!
	stCorrupt, existCorrupt, err := km.Load([]uint16{3}, "b")
	if err != nil {
		t.Fatal(err)
	}
	if existCorrupt {
		t.Fatal("expected exist=false when only unrequested/corrupted checkpoints exist")
	}
	got3, ok3 := stCorrupt.Load(3)
	if !ok3 || !got3.Corrupted || got3.Checkpoint.SeqNo != 0 {
		t.Fatalf("expected vb3 marked Corrupted=true with SeqNo=0, got %+v", got3)
	}
	if _, leaked := stCorrupt.Load(9); leaked {
		t.Fatal("unrequested vb9 leaked into state")
	}
	if _, leaked := stCorrupt.Load(1); leaked {
		t.Fatal("unrequested vb1 leaked into state")
	}

	// Request vb 1 and 2: newer cross-partition timestamp wins deterministically.
	stReq, existReq, err := km.Load([]uint16{1, 2}, "b")
	if err != nil || !existReq {
		t.Fatalf("expected exist=true, got exist=%v err=%v", existReq, err)
	}
	got1, _ := stReq.Load(1)
	if got1.Checkpoint.SeqNo != 20 {
		t.Fatalf("expected newer cross-partition seq 20, got %d", got1.Checkpoint.SeqNo)
	}
	if _, leaked := stReq.Load(9); leaked {
		t.Fatal("unrequested vb9 leaked into state")
	}
}

type roundRobinClient struct {
	gKafka.Client
}

func (*roundRobinClient) Producer(_ func([]kafka.Message, error)) *kafka.Writer {
	return &kafka.Writer{Addr: kafka.TCP("127.0.0.1:1"), Balancer: &kafka.RoundRobin{}}
}

func TestKafkaMetadataEdgeCasesAndPanicConstructor(t *testing.T) {
	// NewKafkaMetadata panics on invalid config.
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic from NewKafkaMetadata on missing topic")
			}
		}()
		_ = NewKafkaMetadata(&fakeMetadataClient{}, map[string]string{}, "grp")
	}()

	// Empty vbIDs returns empty state cleanly without hitting Kafka.
	km := &kafkaMetadata{groupName: "grp", topic: "cp"}
	st, exist, err := km.LoadContext(context.Background(), nil, "u")
	if err != nil || exist || st == nil {
		t.Fatalf("expected empty state for empty vbIDs, got st=%v exist=%v err=%v", st, exist, err)
	}
	if err := km.ClearContext(context.Background(), nil); err != nil {
		t.Fatalf("expected nil on empty ClearContext, got %v", err)
	}
	if err := km.ClearContext(context.Background(), []uint16{1}); err == nil {
		t.Fatal("expected error on ClearContext with nil writer")
	}
	if err := km.SaveContext(
		context.Background(),
		map[uint16]*models.CheckpointDocument{1: sampleCheckpoint(1, 1, "u")},
		map[uint16]bool{1: true},
		"u",
	); err == nil {
		t.Fatal("expected error on SaveContext with nil writer")
	}

	// Malformed or overflowing vbID suffixes are rejected.
	if _, ok := parseCheckpointVbID("grp:checkpoint:notanumber", "grp"); ok {
		t.Fatal("expected non-numeric vbID rejected")
	}
	if _, ok := parseCheckpointVbID("grp:checkpoint:70000", "grp"); ok {
		t.Fatal("expected uint16 overflow vbID rejected")
	}
	gotID, err := formatCheckpointID(42, "grp")
	if err != nil || !strings.Contains(string(gotID), "42") {
		t.Fatalf("unexpected formatCheckpointID: %q err=%v", gotID, err)
	}

	// End-offsets error propagates via LoadContext.
	kmErr := &kafkaMetadata{
		kafkaClient: &fakeMetadataClient{
			partitions:    []int{0},
			endOffsetsErr: errors.New("offsets boom"),
		},
		topic:     "cp",
		groupName: "grp",
	}
	if _, _, err := kmErr.Load([]uint16{0}, "u"); err == nil {
		t.Fatal("expected offset error propagated")
	}
}
