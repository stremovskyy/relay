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
	storetest.Run(t, func(t *testing.T) storetest.Journal {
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

func TestUnpublishedPageIsInvisibleAndReplacedOnRetry(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}

	defer s.Close()

	key := store.Key{Namespace: "test", Service: "worker", Tenant: "t", Run: "retry"}
	commit := func(data string) error {
		return s.Update(ctx, key, func(tx store.Transaction) error {
			if id := tx.AppendPage([]byte(data)); id != 1 {
				t.Fatalf("expected first page, got %d", id)
			}

			tx.Record().Data = []byte(data)

			return nil
		})
	}

	// Fail publication after the page reaches disk.
	block := filepath.Join(dir, recordName(key))

	if err = os.Mkdir(block, 0700); err != nil {
		t.Fatal(err)
	}

	if err = commit("aborted"); err == nil {
		t.Fatal("published a blocked record")
	}

	if err = os.Remove(block); err != nil {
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

	if _, err = s.ReadPage(ctx, key, 1); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("unpublished page visible after restart", err)
	}

	if err = commit("retry"); err != nil {
		t.Fatal(err)
	}

	got, err := s.ReadPage(ctx, key, 1)

	if err != nil || string(got) != "retry" {
		t.Fatalf("page=%q err=%v", got, err)
	}

	entries, err := os.ReadDir(dir)

	if err != nil || len(entries) != 3 {
		t.Fatalf("expected only lock, page and record: %v %v", entries, err)
	}
}
