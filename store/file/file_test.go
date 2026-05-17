//go:build unix

package file

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stremovskyy/relay/internal/storetest"
	"github.com/stremovskyy/relay/store"
)

func TestRestartAndExclusiveLock(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}

	if duplicate, err := Open(dir); err == nil {
		duplicate.Close()

		t.Fatal("second process lock accepted")
	}

	key := store.Key{Namespace: "test", Service: "one", Tenant: "t", Run: "run"}

	if err = s.Update(context.Background(), key, func(tx store.Transaction) error {
		tx.AppendPage([]byte("items"))
		tx.Record().Data = []byte(`{"value":1}`)

		return nil
	}); err != nil {
		t.Fatal(err)
	}

	aborted := errors.New("abort")

	if err = s.Update(context.Background(), key, func(tx store.Transaction) error { tx.Record().Data = []byte("invalid"); return aborted }); !errors.Is(
		err,
		aborted,
	) {
		t.Fatal(err)
	}

	if err = s.Close(); err != nil {
		t.Fatal(err)
	}

	s, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}

	defer s.Close()

	row, err := s.Get(context.Background(), key)

	if err != nil || string(row.Data) != `{"value":1}` {
		t.Fatalf("row=%+v err=%v", row, err)
	}

	if data, err := s.ReadPage(context.Background(), key, 1); err != nil || string(data) != "items" {
		t.Fatalf("restart page=%q %v", data, err)
	}

	row.Data[0] = 'X'
	again, _ := s.Get(context.Background(), key)

	if again.Data[0] != '{' {
		t.Fatal("aliased data")
	}
}

func TestStoreContract(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store {
		s, err := Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		})

		return s
	})
}

func TestRejectSymlinkRecord(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(t.TempDir(), "private")

	if err := os.WriteFile(target, []byte(`{}`), 0600); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(target, filepath.Join(dir, "entry.json")); err != nil {
		t.Fatal(err)
	}

	s, err := Open(dir)
	if err == nil {
		s.Close()

		t.Fatal("followed record symlink")
	}
}

func TestRestartRebuildsDeadlines(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	k := store.Key{Namespace: "test", Service: "worker", Tenant: "t", Run: "run"}

	if err = s.Update(ctx, k, func(tx store.Transaction) error { tx.Record().WakeAt = 10; return nil }); err != nil {
		t.Fatal(err)
	}

	if err = s.Close(); err != nil {
		t.Fatal(err)
	}

	s, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}

	defer s.Close()

	keys, err := s.Due(ctx, k.Namespace, k.Service, 1)

	if err != nil || len(keys) != 1 || keys[0] != k {
		t.Fatalf("missing after restart: %v, %v", keys, err)
	}
}
