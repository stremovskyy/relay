// Package sql delivers signed Relay envelopes through MySQL or PostgreSQL.
// The application owns the database pool and provisions the queue schema.
package sql

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/internal/routing"
	"github.com/stremovskyy/relay/internal/sqldialect"
)

// Dialect selects the MySQL or PostgreSQL implementation of the queue.
type Dialect = sqldialect.Dialect

const (
	MySQL      = sqldialect.MySQL
	PostgreSQL = sqldialect.PostgreSQL
)

// Config scopes delivery to a namespace. The default poll interval is 100 ms and the default lease is 30 seconds.
type Config struct {
	Namespace    string
	PollInterval time.Duration
	// Lease controls redelivery after a failed or interrupted acceptance.
	Lease time.Duration
}

// Transport delivers Relay envelopes through a shared relay_messages table.
type Transport struct {
	queue queue
	cfg   Config
}

type delivery struct {
	id, attempt int64
	body        []byte
}

type queue interface {
	publish(context.Context, string, []byte) error
	claim(context.Context, string) (delivery, bool, error)
	remove(context.Context, delivery) error
	park(context.Context, delivery) error
}

// New configures a transport on a shared writer. It does not run DDL.
func New(db *sql.DB, dialect Dialect, cfg Config) (*Transport, error) {
	if db == nil || !routing.ValidIdentifier(cfg.Namespace) {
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

	q, err := newQueue(db, dialect, cfg)
	if err != nil {
		return nil, err
	}

	return &Transport{queue: q, cfg: cfg}, nil
}

// Publish coalesces byte-identical pending envelopes without resetting a lease.
// Once accepted, another copy can be queued to elicit a lost Relay ACK.
func (t *Transport) Publish(ctx context.Context, service string, body []byte) error {
	if !routing.ValidIdentifier(service) || len(body) == 0 {
		return errors.New("relay/sql: invalid destination or empty envelope")
	}

	return t.queue.publish(ctx, service, body)
}

func (t *Transport) Consume(ctx context.Context, service string, accept func(context.Context, []byte) error) error {
	if !routing.ValidIdentifier(service) || accept == nil {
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
	d, found, err := t.queue.claim(ctx, service)

	if err != nil || !found {
		return false, err
	}

	err = accept(ctx, d.body)
	if err == nil {
		return true, t.queue.remove(ctx, d)
	}

	if ctx.Err() != nil {
		return false, ctx.Err()
	}

	if errors.Is(err, relay.ErrUnauthorized) {
		// Keep rejected bytes for investigation without blocking the queue.
		if err := t.queue.park(ctx, d); err != nil {
			return true, err
		}

		slog.WarnContext(ctx, "relay/sql: unauthorized envelope parked", "service", service, "id", d.id)

		return true, nil
	}

	// Leave the lease in place for a retry.
	slog.WarnContext(ctx, "relay/sql: delivery deferred", "service", service, "id", d.id, "attempt", d.attempt)

	return true, nil
}

var _ relay.Transport = (*Transport)(nil)
