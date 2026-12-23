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

func TestInvalidEntryReleasesLock(t *testing.T) {
	for _, name := range []string{"broken.json", "directory.json", "linked.page"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, name)
			var err error

			switch name {
			case "broken.json":
				err = os.WriteFile(path, []byte("{"), 0600)
			case "directory.json":
				err = os.Mkdir(path, 0700)
			case "linked.page":
				err = os.Symlink(filepath.Join(dir, "missing"), path)
			}

			if err != nil {
				t.Fatal(err)
			}

			if s, err := Open(dir); err == nil {
				s.Close()

				t.Fatal("invalid journal accepted")
			}

			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}

			s, err := Open(dir)
			if err != nil {
				t.Fatal("cannot reopen repaired journal", err)
			}

			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRetirePagesAndScanAfterRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}

	defer s.Close()

	key := store.Key{Namespace: "test", Service: "worker", Tenant: "a", Run: "run"}
	err = s.Update(ctx, key, func(tx store.Transaction) error {
		tx.AppendPage([]byte("one"))
		tx.AppendPage([]byte("two"))
		tx.Record().Data = []byte("active")

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// An already missing page must not prevent cleanup of later pages.
	if err := os.Remove(filepath.Join(dir, pageName(key, 1))); err != nil {
		t.Fatal(err)
	}

	if _, err := s.ReadPage(ctx, key, 1); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("missing page", err)
	}

	err = s.Update(ctx, key, func(tx store.Transaction) error {
		tx.(store.PagePruner).DiscardPages()
		tx.Record().Data = []byte("retired")

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := os.Stat(filepath.Join(dir, pageName(key, 2))); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("retired page still on disk", err)
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}

	defer s.Close()

	q := store.RunScan{Namespace: key.Namespace, Service: key.Service, Limit: 1, Prefix: 3}
	rows, err := s.ScanRuns(ctx, q)

	if err != nil || len(rows) != 1 || rows[0].Key != key || rows[0].PageCount != 0 || string(rows[0].Data) != "ret" {
		t.Fatalf("scan after restart: %+v, %v", rows, err)
	}

	q.After = store.RunCursor{Tenant: key.Tenant, ID: key.Run}

	if rows, err := s.ScanRuns(ctx, q); err != nil || len(rows) != 0 {
		t.Fatalf("repeated record after cursor: %+v, %v", rows, err)
	}
}

func TestInvalidDirectory(t *testing.T) {
	dir := t.TempDir()

	if err := os.Mkdir(filepath.Join(dir, "LOCK"), 0700); err != nil {
		t.Fatal(err)
	}

	file := filepath.Join(dir, "regular")

	if err := os.WriteFile(file, nil, 0600); err != nil {
		t.Fatal(err)
	}

	for _, path := range []string{"", file, dir} {
		if s, err := Open(path); err == nil {
			s.Close()

			t.Fatalf("opened invalid journal path %q", path)
		}
	}
}

func TestCanceledAndClosedOperations(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	defer s.Close()

	key := store.Key{Namespace: "test", Service: "worker", Tenant: "a", Run: "run"}
	apply := func(store.Transaction) error {
		t.Fatal("unexpected write")

		return nil
	}
	check := func(ctx context.Context, want string) {
		t.Helper()
		checkError := func(name string, err error) {
			t.Helper()

			if err == nil || err.Error() != want {
				t.Fatalf("%s: got %v, want %q", name, err, want)
			}
		}
		_, err := s.Get(ctx, key)
		checkError("Get", err)
		_, err = s.ReadPage(ctx, key, 1)
		checkError("ReadPage", err)
		_, err = s.Due(ctx, key.Namespace, key.Service, 1)
		checkError("Due", err)
		checkError("Update", s.Update(ctx, key, apply))
		checkError("UpdateBatch", s.UpdateBatch(ctx, []store.Change{{Key: key, Apply: apply}}))
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	check(ctx, context.Canceled.Error())

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	check(context.Background(), "relay/file: closed")

	if _, err := s.ScanRuns(context.Background(), store.RunScan{Limit: 1}); err == nil {
		t.Fatal("scan on closed store")
	}
}
