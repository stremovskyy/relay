// Package storetest shares persistence contract tests between shipped backends.
package storetest

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/stremovskyy/relay/store"
)

// Journal requires the capabilities shared by all built-in stores.
type Journal interface {
	store.ChangeReader
	store.PrefixReader
	store.BatchUpdater
	store.DueUpdater
}

// CheckConditionalRead verifies revision checks on every shipped journal.
func CheckConditionalRead(t *testing.T, ctx context.Context, s Journal, key store.Key) {
	t.Helper()

	if _, err := s.GetIfChanged(ctx, key, 1); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing record: %v", err)
	}

	if _, err := s.GetPrefix(ctx, key, 2); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing prefix: %v", err)
	}

	payload := []byte{1, 0, 0xff}

	if err := s.Update(ctx, key, func(tx store.Transaction) error {
		tx.Record().Data = payload
		tx.Record().WakeAt = store.Idle

		return nil
	}); err != nil {
		t.Fatal(err)
	}

	for _, size := range []int{0, 2, 16} {
		row, err := s.GetPrefix(ctx, key, size)

		if err != nil || row.Key != key || row.Revision != 1 ||
			!bytes.Equal(row.Data, payload[:min(len(payload), size)]) {
			t.Fatalf("prefix length %d: %+v %v", size, row, err)
		}

		if len(row.Data) > 0 {
			row.Data[0] = 42
		}
	}

	row, err := s.GetIfChanged(ctx, key, 1)

	if err != nil || row.Revision != 1 || row.Data != nil || row.WakeAt != store.Idle {
		t.Fatalf("unchanged: %+v %v", row, err)
	}

	row, err = s.GetIfChanged(ctx, key, 0)

	if err != nil || row.Revision != 1 || !bytes.Equal(row.Data, payload) {
		t.Fatalf("changed: %+v %v", row, err)
	}
}

// CheckPages verifies that a page is immutable, run-scoped and published
// only by the transaction that commits its parent record.
func CheckPages(t *testing.T, ctx context.Context, s store.Store, key store.Key) {
	t.Helper()
	payload := []byte("first")

	if err := s.Update(ctx, key, func(tx store.Transaction) error {
		tx.Record().WakeAt = store.Idle
		tx.Record().Data = []byte("root")
		id := tx.AppendPage(payload)
		payload[0] = 'X'
		data, err := tx.ReadPage(id)

		if err != nil || id != 1 || string(data) != "first" {
			t.Fatalf("staged page %d %q %v", id, data, err)
		}

		data[0] = 'X'

		return nil
	}); err != nil {
		t.Fatal(err)
	}

	abort := errors.New("rollback")
	err := s.Update(ctx, key, func(tx store.Transaction) error {
		data, err := tx.ReadPage(1)

		if err != nil || string(data) != "first" {
			t.Fatalf("page %q %v", data, err)
		}

		data[0] = 'X'
		tx.AppendPage([]byte("discard"))

		return abort
	})

	if !errors.Is(err, abort) {
		t.Fatal(err)
	}

	if _, err = s.ReadPage(ctx, key, 2); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("page escaped rollback", err)
	}

	other := key
	other.Tenant = "other"

	if _, err = s.ReadPage(ctx, other, 1); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("page escaped tenant", err)
	}

	if err = s.Update(ctx, key, func(tx store.Transaction) error {
		if tx.AppendPage([]byte("second")) != 2 {
			t.Fatal("wrong next id")
		}

		tx.Record().PageCount = 100

		return nil
	}); err != nil {
		t.Fatal(err)
	}

	row, err := s.Get(ctx, key)

	if err != nil || row.PageCount != 2 || row.Revision != 2 {
		t.Fatalf("record=%+v err=%v", row, err)
	}

	for i, want := range []string{"first", "second"} {
		data, err := s.ReadPage(ctx, key, uint64(i+1))

		if err != nil || string(data) != want {
			t.Fatalf("page %d %q %v", i+1, data, err)
		}
	}
}

func Run(t *testing.T, factory func(*testing.T) Journal) {
	t.Helper()
	key := store.Key{Namespace: "contract", Service: "worker", Tenant: "tenant", Run: "run"}

	t.Run("pages", func(t *testing.T) {
		CheckPages(t, context.Background(), factory(t), key)
	})
	t.Run("claim", func(t *testing.T) {
		CheckClaim(t, context.Background(), factory(t), key)
	})
	t.Run("batch", func(t *testing.T) {
		CheckBatch(t, context.Background(), factory(t), key)
	})
	t.Run("unchanged-read", func(t *testing.T) {
		CheckConditionalRead(t, context.Background(), factory(t), key)
	})
	t.Run("rollback", func(t *testing.T) {
		s := factory(t)
		ctx := context.Background()
		sentinel := errors.New("abort")
		err := s.Update(
			ctx,
			key,

			func(tx store.Transaction) error { tx.Record().Data = []byte("discard"); return sentinel },
		)

		if !errors.Is(err, sentinel) {
			t.Fatal(err)
		}

		if _, err = s.Get(ctx, key); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("failed creation persisted: %v", err)
		}

		if err = s.Update(ctx, key, func(tx store.Transaction) error { tx.Record().Data = []byte("keep"); return nil }); err != nil {
			t.Fatal(err)
		}

		err = s.Update(ctx, key, func(tx store.Transaction) error { tx.Record().Data[0] = 'X'; return sentinel })

		if !errors.Is(err, sentinel) {
			t.Fatal(err)
		}

		row, err := s.Get(ctx, key)

		if err != nil || string(row.Data) != "keep" || row.Revision != 1 {
			t.Fatalf("rollback failed: %+v %v", row, err)
		}

		row.Data[0] = 'X'
		other, err := s.Get(ctx, key)

		if err != nil || string(other.Data) != "keep" {
			t.Fatal("Get aliases persisted data", err)
		}
	})
	t.Run("immutable-identity", func(t *testing.T) {
		s := factory(t)
		err := s.Update(
			context.Background(),
			key,

			func(tx store.Transaction) error { tx.Record().Key.Tenant = "other"; return nil },
		)

		if !errors.Is(err, store.ErrIdentityChanged) {
			t.Fatalf("identity mutation accepted: %v", err)
		}

		if _, err = s.Get(context.Background(), key); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("invalid record committed: %v", err)
		}
	})
	t.Run("owned-revision", func(t *testing.T) {
		s := factory(t)
		ctx := context.Background()

		for i := 1; i <= 3; i++ {
			if err := s.Update(ctx, key, func(tx store.Transaction) error {
				tx.Record().Revision = 900
				tx.Record().Data = []byte("ok")

				return nil
			}); err != nil {
				t.Fatal(err)
			}

			row, err := s.Get(ctx, key)

			if err != nil || row.Revision != uint64(i) {
				t.Fatalf("callback controls revision: %+v %v", row, err)
			}
		}
	})
	t.Run("cancelled-callback", func(t *testing.T) {
		s := factory(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := s.Update(
			ctx,
			key,

			func(store.Transaction) error { t.Fatal("callback on cancelled context"); return nil },
		)

		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
	t.Run("cancel-during-update", func(t *testing.T) {
		s := factory(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		calls := 0
		err := s.Update(ctx, key, func(tx store.Transaction) error {
			calls++
			tx.Record().Data = []byte("discard")
			tx.AppendPage([]byte("discard"))
			cancel()

			return nil
		})

		if !errors.Is(err, context.Canceled) || calls != 1 {
			t.Fatalf("calls=%d err=%v", calls, err)
		}

		if _, err = s.Get(context.Background(), key); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("cancelled record visible: %v", err)
		}

		if _, err = s.ReadPage(context.Background(), key, 1); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("cancelled page visible: %v", err)
		}
	})
	t.Run("due-isolation", func(t *testing.T) {
		s := factory(t)
		ctx := context.Background()

		for _, tenant := range []string{"b", "a"} {
			k := key
			k.Tenant = tenant

			if err := s.Update(ctx, k, func(tx store.Transaction) error { tx.Record().WakeAt = 0; return nil }); err != nil {
				t.Fatal(err)
			}
		}

		hidden := key
		hidden.Namespace = "different"

		if err := s.Update(ctx, hidden, func(tx store.Transaction) error { tx.Record().WakeAt = 0; return nil }); err != nil {
			t.Fatal(err)
		}

		keys, err := s.Due(ctx, key.Namespace, key.Service, 1)

		if err != nil || len(keys) != 1 || keys[0].Tenant != "a" {
			t.Fatalf("unstable order or isolation: %v %v", keys, err)
		}

		keys, err = s.Due(ctx, key.Namespace, "missing", 10)

		if err != nil || len(keys) != 0 {
			t.Fatal(keys, err)
		}

		keys, err = s.Due(ctx, key.Namespace, key.Service, 0)

		if err != nil || len(keys) != 0 {
			t.Fatal(keys, err)
		}
	})
}

// CheckClaim verifies that stale scan results neither create nor rewrite a run.
func CheckClaim(t *testing.T, ctx context.Context, s Journal, key store.Key) {
	t.Helper()
	key.Service += "-claim"
	calls := 0
	claim := func(tx store.Transaction) error {
		calls++
		tx.Record().WakeAt = store.Idle

		return nil
	}

	if err := s.UpdateDue(ctx, key, claim); err != nil || calls != 0 {
		t.Fatal("claimed missing run", err)
	}

	if _, err := s.Get(ctx, key); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("created missing run", err)
	}

	if err := s.Update(ctx, key, func(tx store.Transaction) error {
		tx.Record().Data = []byte("pending")
		tx.Record().WakeAt = 1

		return nil
	}); err != nil {
		t.Fatal(err)
	}

	for range 2 {
		if err := s.UpdateDue(ctx, key, claim); err != nil {
			t.Fatal(err)
		}
	}

	row, err := s.Get(ctx, key)

	if err != nil || calls != 1 || row.Revision != 2 || row.WakeAt != store.Idle {
		t.Fatal("stale claim", calls, row, err)
	}
}
