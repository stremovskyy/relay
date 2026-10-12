// Package records applies journal callbacks to private copies of records.
// Each store owns its locks, clock and commit.
package records

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/store/internal/pages"
)

type transaction struct {
	*pages.Batch

	record *store.Record
	now    time.Time
	tx     *sql.Tx
}

func (t transaction) Record() *store.Record { return t.record }
func (t transaction) Now() time.Time        { return t.now }
func (t transaction) SQL() (*sql.Tx, error) {
	if t.tx == nil {
		return nil, store.ErrNoSQL
	}

	return t.tx, nil
}

// Apply runs fn once. The store owns the identity, revision and page count.
func Apply(
	ctx context.Context,
	r *store.Record,
	batch *pages.Batch,
	now time.Time,
	tx *sql.Tx,
	fn func(store.Transaction) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	key, revision := r.Key, r.Revision

	if err := fn(transaction{batch, r, now.UTC(), tx}); err != nil {
		return err
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if r.Key != key {
		return store.ErrIdentityChanged
	}

	if batch.Discarded > 0 && len(batch.Pending) > 0 {
		return errors.New("relay/store: cannot replace retired pages")
	}

	r.PageCount = batch.Total()
	r.Revision = revision + 1

	return nil
}
