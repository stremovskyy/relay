package storetest

import (
	"context"
	"errors"
	"testing"

	"github.com/stremovskyy/relay/store"
)

// CheckBatch exercises isolation between successful, rejected and missing runs.
func CheckBatch(t *testing.T, ctx context.Context, s Journal, key store.Key) {
	t.Helper()
	key.Service += "-batch"
	seed := func(tx store.Transaction) error {
		tx.Record().Data = []byte("old")
		tx.Record().WakeAt = store.Idle
		tx.AppendPage([]byte("one"))

		return nil
	}
	rejected := errors.New("rejected")
	deadlines := map[string]int64{"batch-a": 1, "batch-b": 2, "batch-c": 3}
	calls := 0
	apply := func(tx store.Transaction) error {
		calls++

		if _, err := tx.SQL(); !errors.Is(err, store.ErrNoSQL) {
			t.Fatal("batch exposed application SQL")
		}

		first, err := tx.ReadPage(1)

		if err != nil || string(first) != "one" {
			t.Fatal(first, err)
		}

		run := tx.Record().Key.Run
		tx.Record().Data = append([]byte{0, 255}, run...)
		tx.Record().WakeAt = deadlines[run]
		tx.AppendPage([]byte("two"))

		if tx.Record().Key.Run == "batch-b" {
			return rejected
		}

		return nil
	}
	var changes []store.Change

	for _, id := range []string{"batch-c", "batch-b", "missing", "batch-a"} {
		key.Run = id

		if id != "missing" {
			if err := s.Update(ctx, key, seed); err != nil {
				t.Fatal(err)
			}
		}

		changes = append(changes, store.Change{Key: key, Apply: apply})
	}

	if err := s.UpdateBatch(ctx, changes); err != nil || calls != 3 {
		t.Fatalf("callbacks=%d err=%v", calls, err)
	}

	for _, change := range changes {
		row, err := s.Get(ctx, change.Key)

		switch change.Key.Run {
		case "missing":
			if !errors.Is(change.Err, store.ErrNotFound) || !errors.Is(err, store.ErrNotFound) {
				t.Fatal("batch created missing run", err, change.Err)
			}

		case "batch-b":
			if !errors.Is(change.Err, rejected) || err != nil || row.Revision != 1 || row.PageCount != 1 ||
				string(row.Data) != "old" ||
				row.WakeAt != store.Idle {
				t.Fatalf("rejected change persisted: %+v %v", row, err)
			}

		default:
			if change.Err != nil || err != nil || row.Revision != 2 || row.PageCount != 2 ||
				row.WakeAt != deadlines[change.Key.Run] ||
				string(row.Data) != "\x00\xff"+change.Key.Run {
				t.Fatalf("missing result: %+v %v %v", row, err, change.Err)
			}

			if p, err := s.ReadPage(ctx, change.Key, 2); err != nil || string(p) != "two" {
				t.Fatal(p, err)
			}
		}
	}

	due, err := s.Due(ctx, key.Namespace, key.Service, 10)

	if err != nil || len(due) != 2 || due[0].Run != "batch-a" || due[1].Run != "batch-c" {
		t.Fatal("incorrect batch deadlines", due, err)
	}

	other := changes[0]
	other.Key.Tenant += "2"

	for _, invalid := range []store.Change{changes[0], other} {
		if err := s.UpdateBatch(ctx, []store.Change{changes[0], invalid}); err == nil || calls != 3 {
			t.Fatal("accepted invalid batch", err)
		}
	}
}
