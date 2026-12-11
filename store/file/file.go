// Package file stores a development journal in an exclusively locked directory.
// Updates sync the file, rename it atomically, then sync the directory.
// Use sqlstore for multiple processes or atomic SQL writes.
package file

import (
	"context"
	"crypto/sha256"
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
	"github.com/stremovskyy/relay/store/internal/records"
	"github.com/stremovskyy/relay/store/internal/schedule"
)

// Store is a single-process journal backed by a directory of records and pages.
type Store struct {
	mu       sync.Mutex
	path     string
	lock     *os.File
	dir      *os.File
	records  records.Map
	schedule schedule.Index
	closed   bool
}

// Open creates or reopens a journal directory and holds its exclusive lock until [Store.Close].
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

	s := &Store{path: path, lock: lock, records: records.Map{}, schedule: make(schedule.Index)}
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

	return s.records.Read(key, revision, limit)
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

func (s *Store) Update(ctx context.Context, key store.Key, fn func(store.Transaction) error) error {
	return s.writeRecord(ctx, key, fn, false)
}

// UpdateDue implements store.DueUpdater.
func (s *Store) UpdateDue(ctx context.Context, key store.Key, fn func(store.Transaction) error) error {
	return s.writeRecord(ctx, key, fn, true)
}

func (s *Store) writeRecord(ctx context.Context, key store.Key, fn func(store.Transaction) error, dueOnly bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return errors.New("relay/file: closed")
	}

	if dueOnly {
		if r, ok := s.records[key]; !ok || r.WakeAt > time.Now().UnixMilli() {
			return nil
		}
	}

	if err := s.update(ctx, key, fn); err != nil {
		return err
	}

	return s.dir.Sync()
}

// UpdateBatch implements store.BatchUpdater.
func (s *Store) UpdateBatch(ctx context.Context, changes []store.Change) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return errors.New("relay/file: closed")
	}

	err := s.records.UpdateBatch(changes, func(k store.Key, apply func(store.Transaction) error) error {
		return s.update(ctx, k, apply)
	})
	if err != nil {
		return err
	}

	return s.dir.Sync()
}

func (s *Store) update(ctx context.Context, key store.Key, fn func(store.Transaction) error) error {
	load := func(id uint64) ([]byte, error) { return s.readPage(key, id) }
	r, batch, err := s.records.Stage(ctx, key, time.Now(), load, fn)
	if err != nil {
		return err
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

	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}

	if err = s.write(recordName(key), raw); err != nil {
		return err
	}

	s.records.Commit(r) // rename may be visible even if directory fsync fails
	s.schedule.Set(key, r.WakeAt)

	if batch.Discarded > 0 {
		// Only remove files after the tombstone has reached stable storage.
		if err := s.dir.Sync(); err != nil {
			return err
		}

		for i := range batch.Discarded {
			if err := os.Remove(filepath.Join(s.path, pageName(key, i+1))); err != nil &&
				!errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}

	return nil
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

func (s *Store) ScanRuns(ctx context.Context, q store.RunScan) ([]store.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, errors.New("relay/file: closed")
	}

	return s.records.Scan(ctx, q)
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

var (
	_ store.Store        = (*Store)(nil)
	_ store.ChangeReader = (*Store)(nil)
	_ store.PrefixReader = (*Store)(nil)
)
