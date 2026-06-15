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
	"strings"
	"sync"
	"time"

	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/store/internal/pages"
	"github.com/stremovskyy/relay/store/internal/schedule"
)

type Store struct {
	mu       sync.Mutex
	path     string
	lock     *os.File
	dir      *os.File
	records  map[store.Key]store.Record
	schedule schedule.Index
	closed   bool
}

func Open(path string) (*Store, error) {
	if path == "" {
		return nil, errors.New("relay/file: directory required")
	}

	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}

	if err := os.MkdirAll(path, 0700); err != nil {
		return nil, err
	}

	lock, err := lockDirectory(path)
	if err != nil {
		return nil, err
	}

	s := &Store{path: path, lock: lock, records: map[store.Key]store.Record{}, schedule: make(schedule.Index)}
	entries, err := os.ReadDir(path)
	if err != nil {
		_ = unlockDirectory(lock)

		return nil, err
	}

	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".page") && entry.Type()&os.ModeSymlink != 0 {
			_ = unlockDirectory(lock)

			return nil, fmt.Errorf("relay/file: symlink page rejected: %s", entry.Name())
		}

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
		s.schedule.Set(r.Key, r.WakeAt)
	}

	// Sync the locked directory without reopening it for every page batch.
	s.dir, err = os.Open(path)
	if err != nil {
		_ = unlockDirectory(lock)

		return nil, err
	}

	return s, nil
}

func recordName(key store.Key) string {
	b, _ := json.Marshal(key)
	sum := sha256.Sum256(b)

	return hex.EncodeToString(sum[:]) + ".json"
}

func pageName(key store.Key, id uint64) string {
	return fmt.Sprintf("%s.%d.page", recordName(key), id)
}

func clone(r store.Record) store.Record { r.Data = append([]byte(nil), r.Data...); return r }
func (s *Store) Get(ctx context.Context, key store.Key) (store.Record, error) {
	return s.GetIfChanged(ctx, key, 0)
}

// GetIfChanged skips the payload copy for an unchanged revision.
func (s *Store) GetIfChanged(ctx context.Context, key store.Key, revision uint64) (store.Record, error) {
	return s.get(ctx, key, revision, -1)
}

// GetPrefix copies only the requested prefix of the record.
func (s *Store) GetPrefix(ctx context.Context, key store.Key, limit int) (store.Record, error) {
	return s.get(ctx, key, 0, max(limit, 0))
}

func (s *Store) get(ctx context.Context, key store.Key, revision uint64, limit int) (store.Record, error) {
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

	if revision != 0 && r.Revision == revision {
		r.Data = nil

		return r, nil
	}

	if limit >= 0 && limit < len(r.Data) {
		r.Data = r.Data[:limit]
	}

	return clone(r), nil
}

func (s *Store) ReadPage(ctx context.Context, key store.Key, id uint64) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if s.closed {
		return nil, errors.New("relay/file: closed")
	}

	if id == 0 || id > s.records[key].PageCount {
		return nil, store.ErrNotFound
	}

	return s.readPage(key, id)
}

func (s *Store) readPage(key store.Key, id uint64) ([]byte, error) {
	data, err := os.ReadFile(filepath.Join(s.path, pageName(key, id)))

	if errors.Is(err, os.ErrNotExist) {
		return nil, store.ErrNotFound
	}

	return data, err
}

type transaction struct {
	*pages.Batch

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

	batch := &pages.Batch{Count: r.PageCount, Load: func(id uint64) ([]byte, error) { return s.readPage(key, id) }}

	if err := fn(transaction{batch, &r, time.Now().UTC()}); err != nil {
		return err
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if r.Key != key {
		return store.ErrIdentityChanged
	}

	for i, data := range batch.Pending {
		if err := s.writePage(pageName(key, batch.Count+uint64(i)+1), data); err != nil {
			return err
		}
	}

	// A crash before publishing PageCount leaves only unreachable files.
	if len(batch.Pending) > 0 {
		if err := s.dir.Sync(); err != nil {
			return err
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	r.PageCount = batch.Total()
	r.Revision = revision + 1
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}

	if err = s.write(recordName(key), raw); err != nil {
		return err
	}

	s.records[key] = clone(r) // rename may be visible even if directory fsync fails
	s.schedule.Set(key, r.WakeAt)

	return s.dir.Sync()
}

// The root's PageCount publishes new pages only after the files and
// directory are synced. A previously interrupted write can leave an
// unreachable page at this ID. Replace it atomically, never truncate it.
func (s *Store) writePage(filename string, data []byte) error {
	f, err := os.OpenFile(filepath.Join(s.path, filename), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)

	if errors.Is(err, os.ErrExist) {
		return s.write(filename, data)
	}

	if err != nil {
		return err
	}

	return writeSynced(f, data)
}

func (s *Store) write(filename string, raw []byte) error {
	tmp, err := os.CreateTemp(s.path, ".relay-*.tmp")
	if err != nil {
		return err
	}

	if err = writeSynced(tmp, raw); err == nil {
		err = os.Rename(tmp.Name(), filepath.Join(s.path, filename))
	}

	if err != nil {
		_ = os.Remove(tmp.Name())
	}

	return err
}

func writeSynced(f *os.File, data []byte) error {
	// The process umask may have removed owner permissions at creation.
	err := f.Chmod(0600)
	if err == nil {
		_, err = f.Write(data)
	}

	if err == nil {
		err = f.Sync()
	}

	closeErr := f.Close()

	if err != nil {
		return err
	}

	return closeErr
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

	return s.schedule.Due(ns, service, time.Now().UnixMilli(), limit), nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}

	s.closed = true

	return errors.Join(s.dir.Close(), unlockDirectory(s.lock))
}

var _ store.Store = (*Store)(nil)
