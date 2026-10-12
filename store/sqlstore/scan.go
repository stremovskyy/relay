package sqlstore

import (
	"context"

	"github.com/stremovskyy/relay/store"
)

// ScanRuns reads at most one page of prefixes using the journal primary key.
func (s *Store) ScanRuns(ctx context.Context, q store.RunScan) ([]store.Record, error) {
	if q.Limit <= 0 || q.Prefix < 0 {
		return nil, nil
	}

	query := "SELECT tenant,run_id,revision,page_count,wake_at,SUBSTR(data,1,?) FROM relay_state WHERE namespace=? AND service=?"
	args := []any{q.Prefix, q.Namespace, q.Service}

	if q.Tenant != "" {
		query += " AND tenant=?"
		args = append(args, q.Tenant)
	}

	if q.After.ID != "" {
		query += " AND (tenant,run_id)>(?,?)"
		args = append(args, q.After.Tenant, q.After.ID)
	}

	query += " ORDER BY tenant,run_id LIMIT ?"
	rows, err := s.db.QueryContext(ctx, s.query(query), append(args, q.Limit)...)
	if err != nil {
		return nil, err
	}

	defer rows.Close()

	var records []store.Record

	for rows.Next() {
		row := store.Record{Key: store.Key{Namespace: q.Namespace, Service: q.Service}}

		if err := rows.Scan(&row.Key.Tenant, &row.Key.Run, &row.Revision, &row.PageCount, &row.WakeAt, &row.Data); err != nil {
			return nil, err
		}

		records = append(records, row)
	}

	return records, rows.Err()
}
