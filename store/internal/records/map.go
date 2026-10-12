package records

import (
	"context"
	"sort"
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

// Scan copies only the selected prefixes under the store lock.
func (m Map) Scan(ctx context.Context, q store.RunScan) ([]store.Record, error) {
	if q.Limit <= 0 || q.Prefix < 0 {
		return nil, nil
	}

	var keys []store.Key

	for key := range m {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		if key.Namespace != q.Namespace || key.Service != q.Service || (q.Tenant != "" && key.Tenant != q.Tenant) {
			continue
		}

		if key.Tenant < q.After.Tenant || (key.Tenant == q.After.Tenant && key.Run <= q.After.ID) {
			continue
		}

		keys = append(keys, key)
	}

	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Tenant != keys[j].Tenant {
			return keys[i].Tenant < keys[j].Tenant
		}

		return keys[i].Run < keys[j].Run
	})
	var rows []store.Record

	for _, key := range keys[:min(len(keys), q.Limit)] {
		r, err := m.Read(key, 0, q.Prefix)
		if err != nil {
			return nil, err
		}

		rows = append(rows, r)
	}

	return rows, nil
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
