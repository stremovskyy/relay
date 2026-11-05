package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestJournalCompressionLimitsAndIntegrity(t *testing.T) {
	small := []byte(`{"a":1}`)

	plain, err := marshalState(json.RawMessage(small), len(small), "limit")

	if err != nil || !bytes.Equal(plain, small) {
		t.Fatal("compressed a small record")
	}

	raw, err := json.Marshal(strings.Repeat("test", compressAt))
	if err != nil {
		t.Fatal(err)
	}

	packed, err := marshalState(json.RawMessage(raw), len(raw), "limit")
	if err != nil {
		t.Fatal(err)
	}

	if packed[0] != zlibState || len(packed) >= len(raw) {
		t.Fatal("expected compressed record")
	}

	var got json.RawMessage
	err = unmarshalState(packed, len(raw), &got)

	if err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("failed round trip at exact limit: %v", err)
	}

	corrupt := bytes.Clone(packed)
	corrupt[len(corrupt)-1] ^= 1

	for _, data := range [][]byte{nil, packed[:1], packed[:len(packed)-1], corrupt, append(bytes.Clone(packed), 0)} {
		if err := unmarshalState(data, len(raw), &got); !errors.Is(err, ErrCorruptState) {
			t.Fatalf("accepted damaged journal, length %d: %v", len(data), err)
		}
	}

	for _, data := range [][]byte{raw, packed} {
		if err := unmarshalState(data, len(raw)-1, &got); !errors.Is(err, ErrCorruptState) {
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

	key := "restart"
	run, err := registered(t, n, w).ForTenant("t").WithKey(key).WithInput(input).Submit(ctx)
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

	replay, err := registered(t, worker, w).ForTenant("t").WithKey(key).WithInput(input).Submit(ctx)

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

	if _, err := registered(t, n, w).ForTenant("t").WithKey("limit").WithInput(make([]int, 64)).Submit(ctx); err == nil {
		t.Fatal("accepted an oversized logical record")
	}

	keys, err := n.cfg.Store.Due(ctx, n.cfg.Namespace, n.Service(), 1)

	if err != nil || len(keys) != 0 {
		t.Fatalf("rejected run became due: %v %v", keys, err)
	}
}

func TestJournalBuffersDoNotAliasDecodedValues(t *testing.T) {
	for _, size := range []int{64, compressAt, maxJournalBuffer + 1} {
		raw, err := json.Marshal(strings.Repeat("a", size))
		if err != nil {
			t.Fatal(err)
		}

		data, err := marshalState(json.RawMessage(raw), len(raw), "limit")
		if err != nil {
			t.Fatal(err)
		}

		saved := bytes.Clone(data)
		var got json.RawMessage

		if err := unmarshalState(data, len(raw), &got); err != nil {
			t.Fatal(err)
		}

		for i := 0; i <= cap(stateReaders)+cap(stateWriters); i++ {
			other, err := marshalState(strings.Repeat("b", size), len(raw), "limit")
			if err != nil {
				t.Fatal(err)
			}

			var msg json.RawMessage

			if err := unmarshalState(other, len(raw), &msg); err != nil {
				t.Fatal(err)
			}
		}

		if !bytes.Equal(data, saved) || !bytes.Equal(got, raw) {
			t.Fatalf("journal data changed on reuse, size %d", size)
		}
	}
}
