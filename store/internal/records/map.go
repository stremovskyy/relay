package records

import (
	"context"
	"time"

	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/store/internal/pages"
)

// Map holds committed records for the memory and file stores under the store lock.
type Map map[store.Key]store.Record

func clone(r store.Record) store.Record {
	r.Data = append([]byte(nil), r.Data...)

	return r
}

func (m Map) Read(key store.Key, revision uint64, limit int) (store.Record, error) {
	r, ok := m[key]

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

// Stage leaves the committed record untouched until the store calls Commit.
func (m Map) Stage(
	ctx context.Context,
	key store.Key,
	now time.Time,
	load func(uint64) ([]byte, error),
	fn func(store.Transaction) error,
) (store.Record, *pages.Batch, error) {
	r := clone(m[key])
	r.Key = key
	batch := &pages.Batch{Count: r.PageCount, Load: load}

	if err := Apply(ctx, &r, batch, now, nil, fn); err != nil {
		return store.Record{}, nil, err
	}

	return r, batch, nil
}

func (m Map) Commit(r store.Record) { m[r.Key] = clone(r) }
