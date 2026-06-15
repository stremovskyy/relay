// Package memory provides an in-process store for tests and demonstrations.
// It is deliberately not a production persistence backend.
package memory

import (
	"context"
	"database/sql"
	"sync"
	"time"

	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/store/internal/pages"
	"github.com/stremovskyy/relay/store/internal/schedule"
)

type Store struct {
	mu       sync.Mutex
	records  map[store.Key]store.Record
	pages    map[store.Key][][]byte
	schedule schedule.Index

	clock func() time.Time
}

func New() *Store { return WithClock(time.Now) }
func WithClock(clock func() time.Time) *Store {
	if clock == nil {
		clock = time.Now
	}

	return &Store{
		pages:    make(map[store.Key][][]byte),
		records:  make(map[store.Key]store.Record),
		schedule: make(schedule.Index),
		clock:    clock,
	}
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

	if id == 0 || id > s.records[key].PageCount {
		return nil, store.ErrNotFound
	}

	return s.readPage(key, id)
}

func (s *Store) readPage(key store.Key, id uint64) ([]byte, error) {
	return append([]byte(nil), s.pages[key][id-1]...), nil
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

	r := clone(s.records[key])
	r.Key = key
	revision := r.Revision

	if err := ctx.Err(); err != nil {
		return err
	}

	batch := &pages.Batch{Count: r.PageCount, Load: func(id uint64) ([]byte, error) { return s.readPage(key, id) }}

	if err := fn(transaction{batch, &r, s.clock().UTC()}); err != nil {
		return err
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if r.Key != key {
		return store.ErrIdentityChanged
	}

	if len(batch.Pending) > 0 {
		s.pages[key] = append(s.pages[key], batch.Pending...)
	}

	r.PageCount = batch.Total()
	r.Revision = revision + 1
	s.records[key] = clone(r)
	s.schedule.Set(key, r.WakeAt)

	return nil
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

var _ store.Store = (*Store)(nil)
