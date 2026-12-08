package metadata

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/models"
	"github.com/segmentio/kafka-go"
)

func TestConnectMetadataConstructorsAndHelpers(t *testing.T) {
	if _, err := NewConnectMetadataWithConfig(nil, nil, "g", "b"); err == nil {
		t.Fatal("expected error for nil client")
	}
	cl := &fakeMetadataClient{}
	if _, err := NewConnectMetadataWithConfig(cl, map[string]string{"topic": "  "}, "g", "b"); err == nil {
		t.Fatal("expected error for empty topic override")
	}
	md, err := NewConnectMetadataWithConfig(cl, map[string]string{"topic": "custom-offsets"}, "g", "b")
	if err != nil {
		t.Fatal(err)
	}
	cm := md.(*connectMetadata)
	if cm.topic != "custom-offsets" || !cm.SupportsDirtyOnlySave() {
		t.Fatalf("unexpected connectMetadata: %+v", cm)
	}
	_ = md.(io.Closer).Close()

	def := NewConnectMetadata(cl, "g", "b").(*connectMetadata)
	if def.topic != defaultConnectMetadataTopic {
		t.Fatalf("expected default topic %q, got %q", defaultConnectMetadataTopic, def.topic)
	}
	_ = def.Close()

	// Nil valueElement produces empty checkpoint document safely.
	emptyDoc := NewCheckpointDocumentFromValueElement(nil, "uuid-1")
	if emptyDoc.BucketUUID != "uuid-1" || emptyDoc.Checkpoint.SeqNo != 0 {
		t.Fatalf("unexpected empty doc: %+v", emptyDoc)
	}

	// keyElement handles whitespace and rejects unexpected JSON token.
	var ke keyElement
	if err := json.Unmarshal([]byte(`  "hello"  `), &ke); err != nil || !ke.IsString || ke.StrVal != "hello" {
		t.Fatalf("unexpected string keyElement: %+v err=%v", ke, err)
	}
	if err := json.Unmarshal([]byte(`123`), &ke); err == nil {
		t.Fatal("expected error for numeric JSON token")
	}
}

func TestConnectMetadataSaveLoadClearAndIsolation(t *testing.T) {
	fw := &fakeTopicWriter{}
	var closed atomic.Int32

	cm := &connectMetadata{
		writer:     fw,
		topic:      "connect-offsets",
		groupName:  "my-connector",
		bucketName: "orders-bucket",
	}

	// Save writes only dirty offsets and handles nil snapshot gracefully.
	noSnap := &models.CheckpointDocument{
		Checkpoint: &models.CheckpointDocumentCheckpoint{VbUUID: 77, SeqNo: 12},
	}
	if err := cm.SaveResetContext(
		context.Background(),
		map[uint16]*models.CheckpointDocument{
			0: sampleCheckpoint(50, 10, "uuid"),
			2: noSnap,
			5: sampleCheckpoint(99, 20, "uuid"),
		},
		map[uint16]bool{0: true, 2: true},
		"uuid",
	); err != nil {
		t.Fatal(err)
	}
	if len(fw.msgs) != 2 {
		t.Fatalf("expected 2 saved connect messages, got %d", len(fw.msgs))
	}

	// Build a shared connect-offsets partition with records from OTHER connectors,
	// OTHER buckets, odd-length keys, malformed keys/values, and tombstones.
	keyVB0, _ := cm.marshalKey(0)
	keyVB2, _ := cm.marshalKey(2)
	valVB0, _ := json.Marshal(valueElement{
		VBUuid:             uint64Ptr(10),
		BySeqNo:            uint64Ptr(50),
		SnapshotStartSeqNo: uint64Ptr(40),
		SnapshotEndSeqNo:   uint64Ptr(60),
	})
	valVB2, _ := json.Marshal(valueElement{
		VBUuid:             uint64Ptr(20),
		BySeqNo:            uint64Ptr(75),
		SnapshotStartSeqNo: uint64Ptr(70),
		SnapshotEndSeqNo:   uint64Ptr(80),
	})

	msgs := []kafka.Message{
		{Offset: 0, Key: keyVB0, Value: valVB0},
		// Must NOT overwrite vbID 0!
		{Offset: 1, Key: []byte(`["other-connector",{"bucket":"orders-bucket","partition":"9"}]`), Value: valVB2},
		{Offset: 2, Key: []byte(`["my-connector",{"bucket":"other-bucket","partition":"0"}]`), Value: valVB2},
		{Offset: 3, Key: []byte(`["odd-element"]`), Value: valVB2},
		{Offset: 4, Key: []byte(`{not-an-array`), Value: valVB2},
		{Offset: 5, Key: []byte(`[{"bucket":"orders-bucket","partition":"0"},"wrong-order"]`), Value: valVB2},
		{Offset: 6, Key: []byte(`["my-connector","also-string"]`), Value: valVB2},
		{Offset: 7, Key: []byte(`["my-connector",{"bucket":"orders-bucket","partition":"not-a-num"}]`), Value: valVB2},
		// Valid vb2 followed by tombstone clears vb2.
		{Offset: 8, Key: keyVB2, Value: valVB2},
		{Offset: 9, Key: keyVB2, Value: nil},
	}

	cm.kafkaClient = &fakeMetadataClient{
		partitions: []int{0},
		endOffsets: []kafka.PartitionOffsets{{Partition: 0, FirstOffset: 0, LastOffset: int64(len(msgs))}},
	}
	cm.readerFactory = func(_ string, _ int, _ int64) topicMessageReader {
		return &fakeTopicReader{msgs: msgs, closed: &closed}
	}

	state, exist, err := cm.Load([]uint16{0, 1, 2}, "uuid")
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if !exist {
		t.Fatal("expected exist=true")
	}
	if closed.Load() != 1 {
		t.Fatalf("expected reader closed once, got %d", closed.Load())
	}

	got0, _ := state.Load(0)
	if got0.Checkpoint.SeqNo != 50 || got0.Checkpoint.VbUUID != 10 {
		t.Fatalf("vbID 0 was corrupted or overwritten: %+v", got0.Checkpoint)
	}
	got1, _ := state.Load(1)
	if got1.Checkpoint.SeqNo != 0 {
		t.Fatalf("expected empty vbID 1, got %+v", got1.Checkpoint)
	}
	got2, _ := state.Load(2)
	if got2.Checkpoint.SeqNo != 0 {
		t.Fatalf("expected tombstoned vbID 2 reset to 0, got %+v", got2.Checkpoint)
	}

	// Clear writes nil tombstones.
	fw.msgs = nil
	if err := cm.Clear(nil); err != nil {
		t.Fatal(err)
	}
	if err := cm.Clear([]uint16{0}); err != nil {
		t.Fatal(err)
	}
	if len(fw.msgs) != 1 || fw.msgs[0].Value != nil {
		t.Fatalf("expected 1 tombstone, got %+v", fw.msgs)
	}

	// Empty Save skips write.
	fw.msgs = nil
	if err := cm.Save(map[uint16]*models.CheckpointDocument{}, map[uint16]bool{}, "uuid"); err != nil {
		t.Fatal(err)
	}
	if len(fw.msgs) != 0 {
		t.Fatal("expected no write for empty Save")
	}

	_ = cm.Close()
	if fw.closed.Load() != 1 {
		t.Fatalf("expected writer closed once")
	}
}

func TestConnectMetadataLoadEdgeCasesAndNilWriter(t *testing.T) {
	// Empty vbIDs returns empty state and exist=false without querying Kafka.
	cmEmpty := &connectMetadata{groupName: "g", bucketName: "b", topic: "connect-offsets"}
	st, exist, err := cmEmpty.LoadContext(context.Background(), nil, "uuid")
	if err != nil || exist || st == nil {
		t.Fatalf("expected empty state for nil vbIDs, got st=%v exist=%v err=%v", st, exist, err)
	}

	// Nil writer returns error on SaveContext and ClearContext (non-empty); empty ClearContext is no-op.
	if err := cmEmpty.ClearContext(context.Background(), nil); err != nil {
		t.Fatalf("expected nil on empty ClearContext, got %v", err)
	}
	if err := cmEmpty.ClearContext(context.Background(), []uint16{0}); err == nil {
		t.Fatal("expected error on ClearContext with nil writer")
	}
	if err := cmEmpty.SaveContext(
		context.Background(),
		map[uint16]*models.CheckpointDocument{0: sampleCheckpoint(1, 1, "uuid")},
		map[uint16]bool{0: true},
		"uuid",
	); err == nil {
		t.Fatal("expected error on SaveContext with nil writer")
	}

	// Unrequested vbID ignored, malformed JSON & null JSON produce Corrupted=true.
	cl := &fakeMetadataClient{
		partitions: []int{0},
		endOffsets: []kafka.PartitionOffsets{{Partition: 0, FirstOffset: 0, LastOffset: 3}},
	}
	cm := &connectMetadata{
		kafkaClient: cl,
		topic:       "connect-offsets",
		groupName:   "g",
		bucketName:  "b",
		readerFactory: func(string, int, int64) topicMessageReader {
			return &fakeTopicReader{
				msgs: []kafka.Message{
					{Partition: 0, Offset: 0, Key: []byte(`["g",{"bucket":"b","partition":"9"}]`), Value: []byte(`{"bySeqno":99}`)},
					{Partition: 0, Offset: 1, Key: []byte(`["g",{"bucket":"b","partition":"1"}]`), Value: []byte(`{bad-json`)},
					{Partition: 0, Offset: 2, Key: []byte(`["g",{"bucket":"b","partition":"2"}]`), Value: []byte(`null`)},
				},
			}
		},
	}
	st2, exist2, err := cm.Load([]uint16{1, 2}, "uuid")
	if err != nil || exist2 {
		t.Fatalf("expected exist=false err=nil for corrupt-only entries, got exist=%v err=%v", exist2, err)
	}
	if _, leaked := st2.Load(9); leaked {
		t.Fatal("unrequested vb9 leaked into connect state")
	}
	for _, vb := range []uint16{1, 2} {
		doc, ok := st2.Load(vb)
		if !ok || !doc.Corrupted || doc.Checkpoint.SeqNo != 0 {
			t.Fatalf("expected vb%d Corrupted=true SeqNo=0, got %+v", vb, doc)
		}
	}

	// Reader error propagates from LoadContext.
	cmErr := &connectMetadata{
		kafkaClient: &fakeMetadataClient{partitionsErr: errors.New("broker error")},
		topic:       "connect-offsets",
		groupName:   "g",
		bucketName:  "b",
	}
	if _, _, err := cmErr.Load([]uint16{0}, "uuid"); err == nil {
		t.Fatal("expected partition error propagated from LoadContext")
	}

	// withDefaultTimeout preserves existing deadline and handles nil context.
	existing, cancelExisting := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelExisting()
	dOrig, _ := existing.Deadline()
	gotCtx, cancelGot := withDefaultTimeout(existing, time.Hour)
	defer cancelGot()
	dGot, _ := gotCtx.Deadline()
	if !dGot.Equal(dOrig) {
		t.Fatalf("expected existing deadline preserved, got %v vs %v", dGot, dOrig)
	}
	//nolint:staticcheck // SA1012: intentionally verifies nil-context defensive guard
	nilCtx, cancelNil := withDefaultTimeout(nil, time.Second)
	defer cancelNil()
	if _, ok := nilCtx.Deadline(); !ok {
		t.Fatal("expected deadline attached for nil context")
	}

	// shouldReplaceEntry & recordCheckpointEntry keep newer cross-partition entry and ignore older.
	tOld := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tNew := tOld.Add(time.Second)
	loaded := make(map[uint16]loadedCheckpointEntry)
	recordCheckpointEntry(loaded, 0, kafka.Message{Partition: 1, Offset: 10, Time: tNew}, sampleCheckpoint(20, 1, "u"), false)
	recordCheckpointEntry(loaded, 0, kafka.Message{Partition: 0, Offset: 99, Time: tOld}, sampleCheckpoint(5, 1, "u"), false)
	if loaded[0].doc.Checkpoint.SeqNo != 20 {
		t.Fatalf("expected older cross-partition entry ignored, got seq=%d", loaded[0].doc.Checkpoint.SeqNo)
	}
	// Tie-break equal timestamp on higher partition.
	recordCheckpointEntry(loaded, 0, kafka.Message{Partition: 2, Offset: 1, Time: tNew}, sampleCheckpoint(30, 1, "u"), false)
	if loaded[0].doc.Checkpoint.SeqNo != 30 {
		t.Fatalf("expected higher partition to win equal timestamp tie, got seq=%d", loaded[0].doc.Checkpoint.SeqNo)
	}
}

type fakeFetcherClient struct {
	fakeMetadataClient
	fetchCalled atomic.Int32
	fetched     map[int][]kafka.Message
}

func (f *fakeFetcherClient) FetchPartitionMessages(
	_ context.Context,
	_ string,
	partition int,
	_ int64,
	_ int64,
	emit func(kafka.Message) bool,
) error {
	f.fetchCalled.Add(1)
	for _, m := range f.fetched[partition] {
		if !emit(m) {
			return nil
		}
	}
	return nil
}

func TestConnectMetadataValidationCorruptedAndFetcherPath(t *testing.T) {
	cl := &fakeMetadataClient{}
	if _, err := NewConnectMetadataWithConfig(cl, nil, "  ", "b"); err == nil {
		t.Fatal("expected error for empty groupName")
	}
	if _, err := NewConnectMetadataWithConfig(cl, nil, "g", "  "); err == nil {
		t.Fatal("expected error for empty bucketName")
	}
	clNonCompact := &fakeMetadataClient{compactedErr: errors.New("not compacted")}
	if _, err := NewConnectMetadataWithConfig(clNonCompact, nil, "g", "b"); err == nil {
		t.Fatal("expected error for non-compacted connect metadata topic")
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic from NewConnectMetadata(nil, ...)")
			}
		}()
		_ = NewConnectMetadata(nil, "g", "b")
	}()

	// Empty JSON object or missing required fields must be flagged Corrupted=true (not valid SeqNo=0).
	cm := &connectMetadata{topic: "connect-offsets", groupName: "g", bucketName: "b"}
	k0, _ := cm.marshalKey(0)
	k1, _ := cm.marshalKey(1)
	fc := &fakeFetcherClient{
		fakeMetadataClient: fakeMetadataClient{
			partitions: []int{0},
			endOffsets: []kafka.PartitionOffsets{{Partition: 0, FirstOffset: 0, LastOffset: 2}},
		},
		fetched: map[int][]kafka.Message{
			0: {
				{Partition: 0, Offset: 0, Key: k0, Value: []byte(`{}`)},
				{Partition: 0, Offset: 1, Key: k1, Value: []byte(`{"vbuuid":1,"bySeqno":5}`)},
			},
		},
	}
	cm.kafkaClient = fc
	st, exist, err := cm.Load([]uint16{0, 1}, "uuid")
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if fc.fetchCalled.Load() != 1 {
		t.Fatalf("expected partitionFetcher path used once, got %d", fc.fetchCalled.Load())
	}
	if exist {
		t.Fatal("expected exist=false when only partial/empty connect records exist")
	}
	for _, vb := range []uint16{0, 1} {
		doc, _ := st.Load(vb)
		if !doc.Corrupted {
			t.Fatalf("expected vb %d marked Corrupted=true, got %+v", vb, doc)
		}
	}
}

func FuzzParseConnectKey(f *testing.F) {
	f.Add([]byte(`["group",{"bucket":"b","partition":"0"}]`))
	f.Add([]byte(`["odd"]`))
	f.Add([]byte(`{}`))
	f.Add([]byte(`null`))
	cm := &connectMetadata{groupName: "group", bucketName: "b"}
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = cm.parseConnectKey(data)
	})
}
