// Package file implements a crash-recoverable, single-process development
// store. Production replicas should use sqlstore. The directory is exclusively
// locked; individual record updates use fsync, atomic rename, and directory
// fsync. Atomic application SQL is intentionally unavailable.
package file

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/stremovskyy/relay/store"
)

type Store struct {
	mu      sync.Mutex
	path    string
	lock    *os.File
	records map[store.Key]store.Record
	closed  bool
}

func Open(path string) (*Store, error) {
	if err := os.MkdirAll(path, 0700); err != nil {
		return nil, err
	}

	lock, err := lockDirectory(path)
	if err != nil {
		return nil, err
	}

	s := &Store{path: path, lock: lock, records: map[store.Key]store.Record{}}
	entries, err := os.ReadDir(path)
	if err != nil {
		_ = unlockDirectory(lock)

		return nil, err
	}

	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}

		if entry.Type()&os.ModeSymlink != 0 {
			_ = unlockDirectory(lock)

			return nil, fmt.Errorf("relay/file: symlink record rejected: %s", entry.Name())
		}

		raw, e := os.ReadFile(filepath.Join(path, entry.Name()))
		if e != nil {
			_ = unlockDirectory(lock)

			return nil, e
		}

		var r store.Record

		if e = json.Unmarshal(raw, &r); e != nil || recordName(r.Key) != entry.Name() {
			_ = unlockDirectory(lock)

			return nil, fmt.Errorf("relay/file: corrupt record %s", entry.Name())
		}

		s.records[r.Key] = r
	}

	return s, nil
}

func recordName(key store.Key) string {
	b, _ := json.Marshal(key)
	sum := sha256.Sum256(b)

	return hex.EncodeToString(sum[:]) + ".json"
}

func clone(r store.Record) store.Record { r.Data = append([]byte(nil), r.Data...); return r }
func (s *Store) Get(ctx context.Context, key store.Key) (store.Record, error) {
	if err := ctx.Err(); err != nil {
		return store.Record{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return store.Record{}, errors.New("relay/file: closed")
	}

	r, ok := s.records[key]

	if !ok {
		return r, store.ErrNotFound
	}

	return clone(r), nil
}

type transaction struct {
	r   *store.Record
	now time.Time
}

func (t transaction) Record() *store.Record { return t.r }
func (t transaction) Now() time.Time        { return t.now }
func (t transaction) SQL() (*sql.Tx, error) { return nil, store.ErrNoSQL }

func (s *Store) Update(ctx context.Context, key store.Key, fn func(store.Transaction) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return errors.New("relay/file: closed")
	}

	r := clone(s.records[key])
	r.Key = key
	revision := r.Revision

	if err := ctx.Err(); err != nil {
		return err
	}

	if err := fn(transaction{&r, time.Now().UTC()}); err != nil {
		return err
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if r.Key != key {
		return store.ErrIdentityChanged
	}

	r.Revision = revision + 1
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}

	tmp, err := os.CreateTemp(s.path, ".relay-*.tmp")
	if err != nil {
		return err
	}

	name := tmp.Name()
	defer os.Remove(name)

	if err = tmp.Chmod(0600); err == nil {
		_, err = tmp.Write(raw)
	}

	if err == nil {
		err = tmp.Sync()
	}

	closeErr := tmp.Close()

	if err == nil {
		err = closeErr
	}

	if err != nil {
		return err
	}

	if err = os.Rename(name, filepath.Join(s.path, recordName(key))); err != nil {
		return err
	}

	s.records[key] = clone(r) // rename may be visible even if directory fsync fails
	dir, err := os.Open(s.path)
	if err != nil {
		return err
	}

	err = dir.Sync()
	_ = dir.Close()

	return err
}

func (s *Store) Due(ctx context.Context, ns, service string, limit int) ([]store.Key, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if limit <= 0 {
		return nil, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, errors.New("relay/file: closed")
	}

	now := time.Now().UnixMilli()
	rows := []store.Record{}

	for _, r := range s.records {
		if r.Key.Namespace == ns && r.Key.Service == service && r.WakeAt <= now {
			rows = append(rows, r)
		}
	}

	sort.Slice(rows, func(i, j int) bool {
		if rows[i].WakeAt == rows[j].WakeAt {
			if rows[i].Key.Run == rows[j].Key.Run {
				return rows[i].Key.Tenant < rows[j].Key.Tenant
			}

			return rows[i].Key.Run < rows[j].Key.Run
		}

		return rows[i].WakeAt < rows[j].WakeAt
	})

	if len(rows) > limit {
		rows = rows[:limit]
	}

	keys := make([]store.Key, len(rows))

	for i, r := range rows {
		keys[i] = r.Key
	}

	return keys, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}

	s.closed = true

	return unlockDirectory(s.lock)
}

var _ store.Store = (*Store)(nil)
