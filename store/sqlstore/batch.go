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

	accepted := make([]store.Record, 0, len(locked))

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

		if err := s.savePages(ctx, tx, r.Key, batch); err != nil {
			return err
		}

		accepted = append(accepted, r)
	}

	// Bound parameters and packet size even for direct callers with large batches.
	for len(accepted) > 0 {
		count, size := 1, len(accepted[0].Data)

		for count < len(accepted) && count < 64 && size+len(accepted[count].Data) <= 4<<20 {
			size += len(accepted[count].Data)
			count++
		}

		if err := s.writeRecords(ctx, tx, accepted[:count]); err != nil {
			return err
		}

		accepted = accepted[count:]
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
		if err := reserveWriter(ctx, tx); err != nil {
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

// Acquire SQLite's writer lock before reading, without creating any rows.
func reserveWriter(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, "UPDATE relay_state SET revision=revision WHERE 0")

	return err
}

func (s *Store) writeRecords(ctx context.Context, tx *sql.Tx, rows []store.Record) error {
	q, args := updateSQL(rows)
	result, err := tx.ExecContext(ctx, s.query(q), args...)
	if err != nil {
		return err
	}

	count, err := result.RowsAffected()
	if err != nil {
		return err
	}

	if count != int64(len(rows)) {
		return store.ErrConflict
	}

	return nil
}

func updateSQL(rows []store.Record) (string, []any) {
	first := rows[0]
	k := first.Key

	if len(rows) == 1 {
		return "UPDATE relay_state SET revision=?, page_count=?, wake_at=?, data=?" + recordWhere + " AND revision=?",
			[]any{
				first.Revision,
				first.PageCount,
				first.WakeAt,
				first.Data,
				k.Namespace,
				k.Service,
				k.Tenant,
				k.Run,
				first.Revision - 1,
			}
	}

	// CASE works on all three dialects. The ELSE column gives PostgreSQL
	// a concrete type for the bound values, including binary payloads.
	var q strings.Builder
	q.WriteString("UPDATE relay_state SET revision=revision+1")
	args := make([]any, 0, 8*len(rows)+3)
	column := func(name string, value func(*store.Record) any) {
		q.WriteString(", " + name + "=CASE run_id")

		for i := range rows {
			q.WriteString(" WHEN ? THEN ?")
			args = append(args, rows[i].Key.Run, value(&rows[i]))
		}

		q.WriteString(" ELSE " + name + " END")
	}
	column("page_count", func(r *store.Record) any { return r.PageCount })
	column("wake_at", func(r *store.Record) any { return r.WakeAt })
	column("data", func(r *store.Record) any { return r.Data })
	q.WriteString(" WHERE namespace=? AND service=? AND tenant=? AND (")
	args = append(args, k.Namespace, k.Service, k.Tenant)

	for i, r := range rows {
		if i > 0 {
			q.WriteString(" OR ")
		}

		q.WriteString("(run_id=? AND revision=?)")
		args = append(args, r.Key.Run, r.Revision-1)
	}

	q.WriteByte(')')

	return q.String(), args
}
