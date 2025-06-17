// Package memory provides an in-process store for tests and demonstrations.
// It is deliberately not a production persistence backend.
package memory

import (
	"context"
	"database/sql"
	"sort"
	"sync"
	"time"

	"github.com/stremovskyy/relay/store"
)

type Store struct {
	mu      sync.Mutex
	records map[store.Key]store.Record

	clock func() time.Time
}

func New() *Store { return WithClock(time.Now) }
func WithClock(clock func() time.Time) *Store {
	if clock == nil {
		clock = time.Now
	}

	return &Store{records: make(map[store.Key]store.Record), clock: clock}
}

func clone(r store.Record) store.Record { r.Data = append([]byte(nil), r.Data...); return r }
func (s *Store) Get(ctx context.Context, key store.Key) (store.Record, error) {
	if err := ctx.Err(); err != nil {
		return store.Record{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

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

	now := s.clock().UnixMilli()
	rows := make([]store.Record, 0)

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

	for i := range rows {
		keys[i] = rows[i].Key
	}

	return keys, nil
}

var _ store.Store = (*Store)(nil)
