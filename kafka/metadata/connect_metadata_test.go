package metadata

import (
	"context"
	"encoding/json"
	"io"
	"sync/atomic"
	"testing"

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
	valVB0, _ := json.Marshal(valueElement{VBUuid: 10, BySeqNo: 50, SnapshotStartSeqNo: 40, SnapshotEndSeqNo: 60})
	valVB2, _ := json.Marshal(valueElement{VBUuid: 20, BySeqNo: 75, SnapshotStartSeqNo: 70, SnapshotEndSeqNo: 80})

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
