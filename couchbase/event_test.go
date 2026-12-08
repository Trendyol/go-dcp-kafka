package couchbase

import (
	"testing"
	"time"

	"github.com/couchbase/gocbcore/v10"
)

func TestEventConstructors(t *testing.T) {
	now := time.Now().UTC()
	vbUUID := gocbcore.VbUUID(123456)

	mut := NewMutateEvent([]byte("k1"), []byte("v1"), "orders", now, 11, 2, 33, 4, vbUUID)
	mut.ScopeName = "shop"
	if !mut.IsMutated || mut.IsDeleted || mut.IsExpired {
		t.Fatalf("unexpected mutate flags: %+v", mut)
	}
	if mut.ScopeName != "shop" || mut.CollectionName != "orders" || mut.VbUuid != vbUUID || mut.SeqNo != 33 || mut.RevNo != 4 || mut.Cas != 11 || mut.VbID != 2 {
		t.Fatalf("unexpected mutate fields: %+v", mut)
	}

	del := NewDeleteEvent([]byte("k2"), []byte("tombstone-body"), "_default", now, 22, 3, 44, 5, vbUUID)
	if !del.IsDeleted || del.IsMutated || del.IsExpired || string(del.Value) != "tombstone-body" {
		t.Fatalf("unexpected delete event: %+v", del)
	}

	exp := NewExpireEvent([]byte("k3"), nil, "_default", now, 33, 4, 55, 6, vbUUID)
	if !exp.IsExpired || exp.IsMutated || exp.IsDeleted || exp.Value != nil {
		t.Fatalf("unexpected expire event: %+v", exp)
	}
}
