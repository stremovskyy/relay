// Package memory provides an in-process store for tests and demonstrations.
// It is deliberately not a production persistence backend.
package memory

import (
	"context"
	"database/sql"
	"sync"
	"time"

	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/store/internal/schedule"
)

type Store struct {
	mu       sync.Mutex
	records  map[store.Key]store.Record
	schedule schedule.Index

	clock func() time.Time
}

func New() *Store { return WithClock(time.Now) }
func WithClock(clock func() time.Time) *Store {
	if clock == nil {
		clock = time.Now
	}

	return &Store{records: make(map[store.Key]store.Record), schedule: make(schedule.Index), clock: clock}
}

func clone(r store.Record) store.Record { r.Data = append([]byte(nil), r.Data...); return r }
func (s *Store) Get(ctx context.Context, key store.Key) (store.Record, error) {
	return s.GetIfChanged(ctx, key, 0)
}

// GetIfChanged skips the payload copy for an unchanged revision.
func (s *Store) GetIfChanged(ctx context.Context, key store.Key, revision uint64) (store.Record, error) {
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

	r := clone(s.records[key])
	r.Key = key
	revision := r.Revision

	if err := ctx.Err(); err != nil {
		return err
	}

	if err := fn(transaction{&r, s.clock().UTC()}); err != nil {
		return err
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if r.Key != key {
		return store.ErrIdentityChanged
	}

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
