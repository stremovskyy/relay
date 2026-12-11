// Package memory implements a volatile journal for tests.
package memory

import (
	"context"
	"sync"
	"time"

	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/store/internal/records"
	"github.com/stremovskyy/relay/store/internal/schedule"
)

// Store keeps journal records and pages in memory for tests.
type Store struct {
	mu       sync.Mutex
	records  records.Map
	pages    map[store.Key][][]byte
	schedule schedule.Index

	clock func() time.Time
}

// New returns an empty journal using the system clock.
func New() *Store { return WithClock(time.Now) }

// WithClock returns an empty journal with a controllable clock for deadlines and leases.
func WithClock(clock func() time.Time) *Store {
	if clock == nil {
		clock = time.Now
	}

	return &Store{
		pages:    make(map[store.Key][][]byte),
		records:  make(records.Map),
		schedule: make(schedule.Index),
		clock:    clock,
	}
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

	return s.records.Read(key, revision, limit)
}

func (s *Store) ReadPage(ctx context.Context, key store.Key, id uint64) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if id == 0 || id > s.records[key].PageCount {
		return nil, store.ErrNotFound
	}

	return s.readPage(key, id)
}

func (s *Store) readPage(key store.Key, id uint64) ([]byte, error) {
	return append([]byte(nil), s.pages[key][id-1]...), nil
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

	if dueOnly {
		if r, ok := s.records[key]; !ok || r.WakeAt > s.clock().UnixMilli() {
			return nil
		}
	}

	return s.update(ctx, key, fn)
}

// UpdateBatch implements store.BatchUpdater.
func (s *Store) UpdateBatch(ctx context.Context, changes []store.Change) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	return s.records.UpdateBatch(changes, func(k store.Key, apply func(store.Transaction) error) error {
		return s.update(ctx, k, apply)
	})
}

func (s *Store) update(ctx context.Context, key store.Key, fn func(store.Transaction) error) error {
	load := func(id uint64) ([]byte, error) { return s.readPage(key, id) }
	r, batch, err := s.records.Stage(ctx, key, s.clock(), load, fn)
	if err != nil {
		return err
	}

	if batch.Discarded > 0 {
		delete(s.pages, key)
	}

	if len(batch.Pending) > 0 {
		s.pages[key] = append(s.pages[key], batch.Pending...)
	}

	s.records.Commit(r)
	s.schedule.Set(key, r.WakeAt)

	return nil
}

func (s *Store) ScanRuns(ctx context.Context, q store.RunScan) ([]store.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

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

	return s.schedule.Due(ns, service, s.clock().UnixMilli(), limit), nil
}

var (
	_ store.Store        = (*Store)(nil)
	_ store.ChangeReader = (*Store)(nil)
	_ store.PrefixReader = (*Store)(nil)
)
