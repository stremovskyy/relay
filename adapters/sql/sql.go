// Package sql delivers signed Relay envelopes through MySQL or PostgreSQL.
// The application owns the database pool and provisions the queue schema.
package sql

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"log/slog"
	"regexp"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/store/sqlstore"
)

var identity = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.-]{0,63}$`)

type Config struct {
	Namespace    string
	PollInterval time.Duration
	// Lease controls redelivery after a failed or interrupted acceptance.
	Lease time.Duration
}

type Transport struct {
	db  *sql.DB
	cfg Config
	q   queries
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

// New configures a transport on a shared writer. It does not run DDL.
func New(db *sql.DB, dialect sqlstore.Dialect, cfg Config) (*Transport, error) {
	if db == nil || !identity.MatchString(cfg.Namespace) {
		return nil, errors.New("relay/sql: database and namespace required")
	}

	if cfg.PollInterval == 0 {
		cfg.PollInterval = 100 * time.Millisecond
	}

	if cfg.Lease == 0 {
		cfg.Lease = 30 * time.Second
	}

	if cfg.PollInterval < 0 || cfg.Lease < time.Millisecond {
		return nil, errors.New("relay/sql: invalid poll interval or lease")
	}

	t := &Transport{db: db, cfg: cfg}

	switch dialect {
	case sqlstore.MySQL:
		t.q = mysql
	case sqlstore.PostgreSQL:
		t.q = postgres
	default:
		return nil, errors.New("relay/sql: unsupported dialect")
	}

	return t, nil
}

// Publish coalesces byte-identical pending envelopes without resetting a lease.
// Once accepted, another copy can be queued to elicit a lost Relay ACK.
func (t *Transport) Publish(ctx context.Context, service string, body []byte) error {
	if !identity.MatchString(service) || len(body) == 0 {
		return errors.New("relay/sql: invalid destination or empty envelope")
	}

	hash := sha256.Sum256(body)
	_, err := t.db.ExecContext(ctx, t.q.publish, t.cfg.Namespace, service, hash[:], body)

	return err
}

func (t *Transport) Consume(ctx context.Context, service string, accept func(context.Context, []byte) error) error {
	if !identity.MatchString(service) || accept == nil {
		return errors.New("relay/sql: valid service and receiver required")
	}

	ticker := time.NewTicker(t.cfg.PollInterval)
	defer ticker.Stop()

	for ctx.Err() == nil {
		found, err := t.deliver(ctx, service, accept)

		if ctx.Err() != nil {
			return nil
		}

		if err != nil {
			return err
		}

		if !found {
			select {
			case <-ctx.Done():
			case <-ticker.C:
			}
		}
	}

	return nil
}

func (t *Transport) deliver(
	ctx context.Context,
	service string,
	accept func(context.Context, []byte) error,
) (bool, error) {
	var id, attempt int64
	var body []byte
	err := t.db.QueryRowContext(ctx, t.q.next, t.cfg.Namespace, service).Scan(&id, &attempt, &body)

	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}

	if err != nil {
		return false, err
	}

	// Competing replicas may read the same row. Only one can advance its
	// attempt. Release the connection before accept uses the journal and
	// publishes an ACK, even when the application shares a single pool.
	result, err := t.db.ExecContext(ctx, t.q.claim, t.cfg.Lease.Microseconds(), id, attempt)
	if err != nil {
		return false, err
	}

	rows, err := result.RowsAffected()

	if err != nil || rows == 0 {
		return true, err
	}

	finish := t.q.remove

	if err := accept(ctx, body); err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}

		if !errors.Is(err, relay.ErrUnauthorized) {
			slog.WarnContext(ctx, "relay/sql: delivery deferred", "service", service, "id", id, "attempt", attempt+1)

			return true, nil
		}

		// Keep rejected bytes for investigation without blocking the queue.
		finish = t.q.park
		slog.WarnContext(ctx, "relay/sql: unauthorized envelope parked", "service", service, "id", id)
	}

	// A slow receiver cannot settle another replica's newer attempt.
	_, err = t.db.ExecContext(ctx, finish, id, attempt+1)

	return true, err
}

var _ relay.Transport = (*Transport)(nil)
