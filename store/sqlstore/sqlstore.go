// Package sqlstore implements the Relay journal with database/sql.
// The application registers the driver and supplies a pool on the writer.
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/stremovskyy/relay/internal/sqldialect"
	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/store/internal/pages"
	"github.com/stremovskyy/relay/store/internal/records"
)

// Dialect selects the database syntax and clock used by the journal.
type Dialect = sqldialect.Dialect

const (
	MySQL      = sqldialect.MySQL
	PostgreSQL = sqldialect.PostgreSQL
	SQLite     = sqldialect.SQLite
)

// Store persists run records and immutable pages on a SQL writer.
type Store struct {
	db      *sql.DB
	dialect Dialect
}

// New wraps an application-owned writer pool. Provision the tables separately and use [Store.Check] to check the columns.
func New(db *sql.DB, dialect Dialect) (*Store, error) {
	if db == nil {
		return nil, errors.New("relay/sqlstore: nil DB")
	}

	if dialect != MySQL && dialect != PostgreSQL && dialect != SQLite {
		return nil, errors.New("relay/sqlstore: unsupported dialect")
	}

	return &Store{db: db, dialect: dialect}, nil
}

func (s *Store) query(q string) string {
	if s.dialect != PostgreSQL {
		return q
	}

	var b strings.Builder
	i := 1

	for _, r := range q {
		if r == '?' {
			fmt.Fprintf(&b, "$%d", i)
			i++
		} else {
			b.WriteRune(r)
		}
	}

	return b.String()
}

func (s *Store) nowQuery() string {
	switch s.dialect {
	case MySQL:
		return "SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)"
	case PostgreSQL:
		return "SELECT CAST(EXTRACT(EPOCH FROM clock_timestamp())*1000 AS BIGINT)"
	default:
		return "SELECT CAST((julianday('now')-2440587.5)*86400000 AS INTEGER)"
	}
}
func keyArgs(k store.Key) []any { return []any{k.Namespace, k.Service, k.Tenant, k.Run} }

const (
	recordWhere  = " WHERE namespace=? AND service=? AND tenant=? AND run_id=?"
	recordKey    = " FROM relay_state" + recordWhere
	selectRecord = "SELECT revision, page_count, wake_at, data" + recordKey
)

func (s *Store) Get(ctx context.Context, k store.Key) (store.Record, error) {
	return s.get(ctx, k, selectRecord, keyArgs(k))
}

// GetPrefix keeps large result payloads out of status queries.
func (s *Store) GetPrefix(ctx context.Context, k store.Key, limit int) (store.Record, error) {
	const q = "SELECT revision, page_count, wake_at, SUBSTR(data,1,?)" + recordKey

	return s.get(ctx, k, q, append([]any{max(limit, 0)}, keyArgs(k)...))
}

// GetIfChanged returns the current revision and omits Data when it matches
// the caller's revision. A missing run still returns store.ErrNotFound.
func (s *Store) GetIfChanged(ctx context.Context, k store.Key, revision uint64) (store.Record, error) {
	const q = "SELECT revision, page_count, wake_at, CASE WHEN revision=? THEN NULL ELSE data END" + recordKey

	return s.get(ctx, k, q, append([]any{revision}, keyArgs(k)...))
}

func (s *Store) get(ctx context.Context, k store.Key, q string, args []any) (store.Record, error) {
	r := store.Record{Key: k}
	err := s.db.QueryRowContext(ctx, s.query(q), args...).Scan(&r.Revision, &r.PageCount, &r.WakeAt, &r.Data)

	if errors.Is(err, sql.ErrNoRows) {
		err = store.ErrNotFound
	}

	return r, err
}

type pageReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *Store) ReadPage(ctx context.Context, k store.Key, id uint64) ([]byte, error) {
	return s.readPage(ctx, s.db, k, id)
}

func (s *Store) readPage(ctx context.Context, db pageReader, k store.Key, id uint64) ([]byte, error) {
	const q = "SELECT data FROM relay_pages WHERE namespace=? AND service=? AND tenant=? AND run_id=? AND page_id=?"
	var data []byte
	err := db.QueryRowContext(ctx, s.query(q), append(keyArgs(k), id)...).Scan(&data)

	if errors.Is(err, sql.ErrNoRows) {
		err = store.ErrNotFound
	}

	return data, err
}

func (s *Store) appendPages(ctx context.Context, tx *sql.Tx, k store.Key, b *pages.Batch) error {
	const insert = "INSERT INTO relay_pages (namespace,service,tenant,run_id,page_id,data) VALUES "

	for i := 0; i < len(b.Pending); {
		var args []any
		var rows []string

		for end := min(i+128, len(b.Pending)); i < end; i++ {
			rows = append(rows, "(?,?,?,?,?,?)")
			args = append(args, keyArgs(k)...)
			args = append(args, b.Count+uint64(i)+1, b.Pending[i])
		}

		if _, err := tx.ExecContext(ctx, s.query(insert+strings.Join(rows, ",")), args...); err != nil {
			return err
		}
	}

	return nil
}

func (s *Store) Update(ctx context.Context, k store.Key, fn func(store.Transaction) error) error {
	return s.update(ctx, k, fn, false)
}

// UpdateDue implements store.DueUpdater. Claims may skip a busy row, but
// ordinary writes and result commits must always wait for its owner.
func (s *Store) UpdateDue(ctx context.Context, k store.Key, fn func(store.Transaction) error) error {
	return s.update(ctx, k, fn, true)
}

func (s *Store) update(ctx context.Context, k store.Key, fn func(store.Transaction) error, dueOnly bool) error {
	tx, err := s.begin(ctx)
	if err != nil {
		return err
	}

	defer tx.Rollback()

	q := selectRecord

	if dueOnly {
		q += " AND wake_at<=(" + s.nowQuery() + ")"
		if s.dialect == SQLite {
			if err := reserveWriter(ctx, tx); err != nil {
				return err
			}
		} else {
			q += " FOR UPDATE SKIP LOCKED"
		}
	} else if s.dialect != SQLite {
		q += " FOR UPDATE"
	}

	r := store.Record{Key: k}
	lock := func() error {
		return tx.QueryRowContext(ctx, s.query(q), keyArgs(k)...).Scan(&r.Revision, &r.PageCount, &r.WakeAt, &r.Data)
	}

	// Lock existing rows directly. SQLite needs a write before the first
	// read. On a cold key the upsert also serializes competing creators.
	if s.dialect != SQLite || dueOnly {
		err = lock()
	}

	if dueOnly && errors.Is(err, sql.ErrNoRows) {
		return nil
	}

	if !dueOnly && (s.dialect == SQLite || errors.Is(err, sql.ErrNoRows)) {
		insert := "INSERT INTO relay_state (namespace,service,tenant,run_id,revision,page_count,wake_at,data) VALUES (?,?,?,?,0,0,?,?)"
		if s.dialect == MySQL {
			insert += " ON DUPLICATE KEY UPDATE run_id=run_id"
		} else {
			insert += " ON CONFLICT (namespace,service,tenant,run_id) DO NOTHING"
		}
		args := append(keyArgs(k), store.Idle, []byte{})

		if _, err = tx.ExecContext(ctx, s.query(insert), args...); err != nil {
			return err
		}

		err = lock()
	}

	if err != nil {
		return err
	}

	now, err := s.clock(ctx, tx)
	if err != nil {
		return err
	}

	batch := s.pages(ctx, tx, r)

	// Never retry fn in the adapter: it may execute business SQL.
	if err = records.Apply(ctx, &r, batch, now, tx, fn); err != nil {
		return err
	}

	if err = s.savePages(ctx, tx, k, batch); err != nil {
		return err
	}

	if err = s.writeRecords(ctx, tx, []store.Record{r}); err != nil {
		return err
	}

	return tx.Commit()
}

func (s *Store) begin(ctx context.Context) (*sql.Tx, error) {
	isolation := sql.LevelReadCommitted

	if s.dialect == SQLite {
		isolation = sql.LevelSerializable
	}

	return s.db.BeginTx(ctx, &sql.TxOptions{Isolation: isolation})
}

func (s *Store) clock(ctx context.Context, tx *sql.Tx) (time.Time, error) {
	var ms int64
	err := tx.QueryRowContext(ctx, s.nowQuery()).Scan(&ms)

	return time.UnixMilli(ms), err
}

func (s *Store) pages(ctx context.Context, tx *sql.Tx, r store.Record) *pages.Batch {
	return &pages.Batch{
		Count: r.PageCount,
		Load:  func(id uint64) ([]byte, error) { return s.readPage(ctx, tx, r.Key, id) },
	}
}

func (s *Store) savePages(ctx context.Context, tx *sql.Tx, k store.Key, batch *pages.Batch) error {
	if batch.Discarded > 0 {
		if _, err := tx.ExecContext(ctx, s.query("DELETE FROM relay_pages"+recordWhere), keyArgs(k)...); err != nil {
			return err
		}
	}

	return s.appendPages(ctx, tx, k, batch)
}

func (s *Store) Due(ctx context.Context, ns, service string, limit int) ([]store.Key, error) {
	keys, _, err := s.DuePage(ctx, ns, service, store.DueCursor{}, limit)

	return keys, err
}

// DuePage keeps scanning past runs owned by other plan versions.
func (s *Store) DuePage(
	ctx context.Context,
	ns, service string,
	after store.DueCursor,
	limit int,
) ([]store.Key, store.DueCursor, error) {
	var last store.DueCursor

	if limit <= 0 {
		return nil, last, nil
	}

	q := "SELECT wake_at,run_id,tenant FROM relay_state WHERE namespace=? AND service=? AND wake_at<=(" + s.nowQuery() + ")"
	args := []any{ns, service}

	if after.Run != "" {
		q += " AND (wake_at,run_id,tenant)>(?,?,?)"
		args = append(args, after.WakeAt, after.Run, after.Tenant)
	}

	q += " ORDER BY wake_at,run_id,tenant LIMIT ?"
	rows, err := s.db.QueryContext(ctx, s.query(q), append(args, limit)...)
	if err != nil {
		return nil, last, err
	}

	defer rows.Close()

	var keys []store.Key

	for rows.Next() {
		if err = rows.Scan(&last.WakeAt, &last.Run, &last.Tenant); err != nil {
			return nil, last, err
		}

		keys = append(keys, store.Key{Namespace: ns, Service: service, Run: last.Run, Tenant: last.Tenant})
	}

	return keys, last, rows.Err()
}

// Check verifies connectivity and the journal columns without running DDL or
// scanning business payloads. It does not validate every index or SQL type.
func (s *Store) Check(ctx context.Context) error {
	return s.checkColumns(
		ctx,
		"SELECT namespace,service,tenant,run_id,revision,page_count,wake_at,data FROM relay_state WHERE 1=0",
		"SELECT namespace,service,tenant,run_id,page_id,data FROM relay_pages WHERE 1=0",
	)
}

// CheckTenantSlots probes the optional admission table without changing data.
func (s *Store) CheckTenantSlots(ctx context.Context) error {
	return s.checkColumns(ctx, "SELECT namespace,service,tenant,leases FROM relay_slots WHERE 1=0")
}

func (s *Store) checkColumns(ctx context.Context, queries ...string) error {
	for _, q := range queries {
		rows, err := s.db.QueryContext(ctx, q)
		if err != nil {
			return fmt.Errorf("relay/sqlstore: journal schema check failed: %w", err)
		}

		if err = rows.Close(); err != nil {
			return err
		}

		if err = rows.Err(); err != nil {
			return err
		}
	}

	return nil
}

var (
	_ store.Store        = (*Store)(nil)
	_ store.ChangeReader = (*Store)(nil)
	_ store.PrefixReader = (*Store)(nil)
)
