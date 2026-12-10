package sqlstore

import (
	"context"
	"database/sql"
	"strings"

	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/store/internal/records"
)

// UpdateBatch locks existing runs in primary key order and shares one commit.
// Only journal writes are allowed, so a rejected callback can safely be
// skipped without a savepoint or a retry of application code.
func (s *Store) UpdateBatch(ctx context.Context, changes []store.Change) error {
	if len(changes) == 0 {
		return nil
	}

	if err := records.CheckBatch(changes); err != nil {
		return err
	}

	tx, err := s.begin(ctx)
	if err != nil {
		return err
	}

	defer tx.Rollback()

	locked, err := s.lockBatch(ctx, tx, changes)
	if err != nil {
		return err
	}

	now, err := s.clock(ctx, tx)
	if err != nil {
		return err
	}

	for i := range changes {
		c := &changes[i]
		r, ok := locked[c.Key.Run]

		if !ok {
			c.Err = store.ErrNotFound
			continue
		}

		batch := s.pages(ctx, tx, r)
		c.Err = records.Apply(ctx, &r, batch, now, nil, c.Apply)

		if c.Err != nil {
			continue
		}

		if err := s.save(ctx, tx, &r, batch); err != nil {
			return err
		}
	}

	return tx.Commit()
}

func (s *Store) lockBatch(ctx context.Context, tx *sql.Tx, changes []store.Change) (map[string]store.Record, error) {
	key := changes[0].Key
	args := []any{key.Namespace, key.Service, key.Tenant}

	for _, c := range changes {
		args = append(args, c.Key.Run)
	}

	q := "SELECT run_id, revision, page_count, wake_at, data FROM relay_state WHERE namespace=? AND service=? AND tenant=? AND run_id IN (?" + strings.Repeat(
		",?",
		len(changes)-1,
	) + ") ORDER BY run_id"
	if s.dialect == SQLite {
		// Acquire SQLite's writer lock before reading, without creating any rows.
		if _, err := tx.ExecContext(ctx, "UPDATE relay_state SET revision=revision WHERE 0"); err != nil {
			return nil, err
		}
	} else {
		q += " FOR UPDATE"
	}
	rows, err := tx.QueryContext(ctx, s.query(q), args...)
	if err != nil {
		return nil, err
	}

	defer rows.Close()

	locked := make(map[string]store.Record, len(changes))

	for rows.Next() {
		r := store.Record{Key: key}

		if err := rows.Scan(&r.Key.Run, &r.Revision, &r.PageCount, &r.WakeAt, &r.Data); err != nil {
			return nil, err
		}

		locked[r.Key.Run] = r
	}

	return locked, rows.Err()
}
