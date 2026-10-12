package sqlstore

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/stremovskyy/relay/store"
)

// UpdateSlots locks one tenant's bounded lease set on the journal writer.
// There are no connections held between a claim and handler completion.
func (s *Store) UpdateSlots(ctx context.Context, journal store.Transaction, change func(map[string]int64) error) error {
	tx, err := journal.SQL()
	if err != nil {
		return err
	}

	key := journal.Record().Key
	args := []any{key.Namespace, key.Service, key.Tenant}
	const scope = " WHERE namespace=? AND service=? AND tenant=?"
	insert := "INSERT INTO relay_slots (namespace,service,tenant,leases) VALUES (?,?,?,'{}')"
	if s.dialect == MySQL {
		insert += " ON DUPLICATE KEY UPDATE tenant=tenant"
	} else {
		insert += " ON CONFLICT DO NOTHING"
	}

	if _, err = tx.ExecContext(ctx, s.query(insert), args...); err != nil {
		return err
	}

	query := "SELECT leases FROM relay_slots" + scope

	if s.dialect != SQLite {
		query += " FOR UPDATE"
	}

	var data []byte

	if err = tx.QueryRowContext(ctx, s.query(query), args...).Scan(&data); err != nil {
		return err
	}

	var leases map[string]int64

	if json.Unmarshal(data, &leases) != nil || leases == nil {
		return errors.New("relay/sqlstore: invalid tenant leases")
	}

	if err = change(leases); err != nil {
		return err
	}

	raw, err := json.Marshal(leases)
	if err != nil {
		return err
	}

	_, err = tx.ExecContext(
		ctx,
		s.query("UPDATE relay_slots SET leases=?"+scope),
		string(raw),
		key.Namespace,
		key.Service,
		key.Tenant,
	)

	return err
}
