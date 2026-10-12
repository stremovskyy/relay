package sql

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"time"
)

type sqlQueue struct {
	db        *sql.DB
	namespace string
	lease     time.Duration
	queries   queries
}

type queries struct {
	publish, next, claim, remove, park string
}

var mysql = queries{
	publish: `INSERT INTO relay_messages (namespace,service,digest,body) VALUES (?,?,?,?)
		ON DUPLICATE KEY UPDATE id=id`,
	next: `SELECT id,attempt,body FROM relay_messages
		WHERE namespace=? AND service=? AND available_at<=CURRENT_TIMESTAMP(3)
		ORDER BY available_at,id LIMIT 1`,
	claim: `UPDATE relay_messages SET attempt=attempt+1,
		available_at=TIMESTAMPADD(MICROSECOND,?,CURRENT_TIMESTAMP(3)) WHERE id=? AND attempt=? AND available_at IS NOT NULL`,
	remove: "DELETE FROM relay_messages WHERE id=? AND attempt=?",
	park:   "UPDATE relay_messages SET available_at=NULL WHERE id=? AND attempt=?",
}

var postgres = queries{
	publish: `INSERT INTO relay_messages (namespace,service,digest,body) VALUES ($1,$2,$3,$4)
		ON CONFLICT (namespace,service,digest) DO NOTHING`,
	next: `SELECT id,attempt,body FROM relay_messages
		WHERE namespace=$1 AND service=$2 AND available_at<=CURRENT_TIMESTAMP
		ORDER BY available_at,id LIMIT 1`,
	claim: `UPDATE relay_messages SET attempt=attempt+1,
		available_at=CURRENT_TIMESTAMP + $1::bigint * INTERVAL '1 microsecond' WHERE id=$2 AND attempt=$3 AND available_at IS NOT NULL`,
	remove: "DELETE FROM relay_messages WHERE id=$1 AND attempt=$2",
	park:   "UPDATE relay_messages SET available_at=NULL WHERE id=$1 AND attempt=$2",
}

func newQueue(db *sql.DB, dialect Dialect, cfg Config) (*sqlQueue, error) {
	q := &sqlQueue{db: db, namespace: cfg.Namespace, lease: cfg.Lease}

	switch dialect {
	case MySQL:
		q.queries = mysql
	case PostgreSQL:
		q.queries = postgres
	default:
		return nil, errors.New("relay/sql: unsupported dialect")
	}

	return q, nil
}

func (q *sqlQueue) check(ctx context.Context) error {
	rows, err := q.db.QueryContext(
		ctx,
		"SELECT id,namespace,service,digest,body,attempt,available_at FROM relay_messages WHERE 1=0",
	)
	if err != nil {
		return err
	}

	return errors.Join(rows.Close(), rows.Err())
}

func (q *sqlQueue) publish(ctx context.Context, service string, body []byte) error {
	hash := sha256.Sum256(body)
	_, err := q.db.ExecContext(ctx, q.queries.publish, q.namespace, service, hash[:], body)

	return err
}

// Competing replicas can read the same row. Only the winner advances the
// attempt. Release the connection before accept needs the journal or an ACK.
func (q *sqlQueue) claim(ctx context.Context, service string) (delivery, bool, error) {
	for {
		var d delivery
		err := q.db.QueryRowContext(ctx, q.queries.next, q.namespace, service).Scan(&d.id, &d.attempt, &d.body)

		if errors.Is(err, sql.ErrNoRows) {
			return delivery{}, false, nil
		}

		if err != nil {
			return delivery{}, false, err
		}

		result, err := q.db.ExecContext(ctx, q.queries.claim, q.lease.Microseconds(), d.id, d.attempt)
		if err != nil {
			return delivery{}, false, err
		}

		rows, err := result.RowsAffected()
		if err != nil {
			return delivery{}, false, err
		}

		if rows == 0 {
			continue
		}

		d.attempt++

		return d, true, nil
	}
}

// Fence both outcomes by attempt so a late receiver cannot settle a newer lease.
func (q *sqlQueue) remove(ctx context.Context, d delivery) error {
	_, err := q.db.ExecContext(ctx, q.queries.remove, d.id, d.attempt)

	return err
}

func (q *sqlQueue) park(ctx context.Context, d delivery) error {
	_, err := q.db.ExecContext(ctx, q.queries.park, d.id, d.attempt)

	return err
}
