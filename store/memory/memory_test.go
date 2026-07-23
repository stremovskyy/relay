package memory

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stremovskyy/relay/internal/storetest"
	"github.com/stremovskyy/relay/store"
)

func TestStoreContract(t *testing.T) {
	storetest.Run(t, func(*testing.T) storetest.Journal { return New() })
}

func TestDueRescheduleRollbackAndStableOrder(t *testing.T) {
	now := time.UnixMilli(10)
	s := WithClock(func() time.Time { return now })
	ctx := context.Background()
	key := store.Key{Namespace: "test", Service: "worker", Tenant: "tenant"}
	set := func(run string, at int64, abort error) {
		t.Helper()
		key.Run = run

		if err := s.Update(ctx, key, func(tx store.Transaction) error { tx.Record().WakeAt = at; return abort }); err != abort {
			t.Fatal(err)
		}
	}
	check := func(limit int, want ...string) {
		t.Helper()
		keys, err := s.Due(ctx, key.Namespace, key.Service, limit)
		var got []string

		for _, k := range keys {
			got = append(got, k.Run)
		}

		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("due %v want %v: %v", got, want, err)
		}
	}
	set("later", 11, nil)
	set("b", 9, nil)
	set("a", 9, nil)
	set("first", 3, nil)
	check(2, "first", "a")
	check(3, "first", "a", "b")
	set("first", store.Idle, errors.New("abort"))
	check(1, "first")
	set("first", store.Idle, nil)
	set("later", 1, nil)
	set("b", 20, nil)
	check(10, "later", "a")
	now = time.UnixMilli(20)
	check(10, "later", "a", "b")
	set("a", store.Idle, nil)
	set("b", store.Idle, nil)
	set("later", store.Idle, nil)
	check(10)
	set("first", 0, nil)
	check(1, "first")
}
