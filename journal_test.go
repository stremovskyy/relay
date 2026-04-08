package relay

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
)

func TestJournalCompressionLimitsAndIntegrity(t *testing.T) {
	small := []byte(`{"a":1}`)

	if !bytes.Equal(packState(small), small) {
		t.Fatal("compressed a small record")
	}

	raw := bytes.Repeat([]byte("test"), compressAt)
	packed := packState(raw)

	if packed[0] != zlibState || len(packed) >= len(raw) {
		t.Fatal("expected compressed record")
	}

	got, err := unpackState(packed, len(raw))

	if err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("failed round trip at exact limit: %v", err)
	}

	corrupt := bytes.Clone(packed)
	corrupt[len(corrupt)-1] ^= 1

	for _, data := range [][]byte{nil, packed[:1], packed[:len(packed)-1], corrupt, append(bytes.Clone(packed), 0)} {
		if _, err := unpackState(data, len(raw)); !errors.Is(err, ErrCorruptState) {
			t.Fatalf("accepted damaged journal, length %d: %v", len(data), err)
		}
	}

	for _, data := range [][]byte{raw, packed} {
		if _, err := unpackState(data, len(raw)-1); !errors.Is(err, ErrCorruptState) {
			t.Fatalf("exceeded logical state limit: %v", err)
		}
	}
}

func TestCompressedEachRestartsAndReplaysInOrder(t *testing.T) {
	ctx := context.Background()
	calls := 0
	handler := func(_ Call, i int) (int, error) {
		calls++

		return i, nil
	}
	c, w := batchWorker(t, handler)
	n := c.nodes[0]
	input := make([]int, 20)

	for i := range input {
		input[i] = len(input) - i
	}

	key := Key{"t", "restart"}
	run, err := Start(ctx, n, w, key, input)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 1)
	row, err := n.cfg.Store.Get(ctx, n.key(run.Tenant, run.ID))

	if err != nil || len(row.Data) == 0 || row.Data[0] != zlibState {
		t.Fatalf("expected compressed pending work: %v", err)
	}

	restarted, _ := batchWorker(t, handler)
	worker := restarted.nodes[0]
	worker.cfg.Store = n.cfg.Store
	view, err := worker.Inspect(ctx, run.Tenant, run.ID)
	first := itemID(w.Definition().Result, 0)

	if err != nil || len(view.Snapshot.Steps) != len(input)+1 || view.Snapshot.Steps[first].State != string(success) {
		t.Fatalf("missing child progress: %+v %v", view.Snapshot.Steps, err)
	}

	replay, err := Start(ctx, worker, w, key, input)

	if err != nil || replay.ID != run.ID {
		t.Fatalf("replay changed identity: %v", err)
	}

	restarted.pump(t, len(input))
	snap, err := run.Snapshot(ctx)

	if err != nil || snap.State != Succeeded || len(snap.Steps) != len(input)+1 || calls != len(input) {
		t.Fatalf("state=%s steps=%d calls=%d err=%v", snap.State, len(snap.Steps), calls, err)
	}

	got, err := replay.Wait(ctx)

	if err != nil || !slices.Equal(got, input) {
		t.Fatalf("result=%v err=%v", got, err)
	}
}

func TestCompressionDoesNotBypassWriteLimit(t *testing.T) {
	c, w := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]
	n.cfg.MaxStateBytes = compressAt
	ctx := context.Background()

	if _, err := Start(ctx, n, w, Key{"t", "limit"}, make([]int, 64)); err == nil {
		t.Fatal("accepted an oversized logical record")
	}

	keys, err := n.cfg.Store.Due(ctx, n.cfg.Namespace, n.Service(), 1)

	if err != nil || len(keys) != 0 {
		t.Fatalf("rejected run became due: %v %v", keys, err)
	}
}
