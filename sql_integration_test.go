//go:build cgo && relay_sqlite_test

package relay

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"github.com/stremovskyy/relay/internal/storetest"
	_ "github.com/stremovskyy/relay/internal/testsqlite"
	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/store/sqlstore"
	memoryTransport "github.com/stremovskyy/relay/transport/memory"
)

func sqlDatabase(t *testing.T) (*sql.DB, *sqlstore.Store) {
	t.Helper()
	db, err := sql.Open("relay_test_sqlite", filepath.Join(t.TempDir(), "relay.db"))
	if err != nil {
		t.Fatal(err)
	}

	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	s, err := sqlstore.New(db, sqlstore.SQLite)
	if err != nil {
		t.Fatal(err)
	}

	storetest.CreateSchema(t, context.Background(), db, "store/sqlstore/schema/sqlite.sql")

	return db, s
}

func TestSQLJournalAndBusinessRowsRollbackTogether(t *testing.T) {
	db, s := sqlDatabase(t)
	ctx := context.Background()

	if _, err := db.Exec("CREATE TABLE business (id TEXT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}

	key := store.Key{Namespace: "ns", Service: "svc", Tenant: "tenant", Run: "run"}
	sentinel := errors.New("rollback")
	err := s.Update(ctx, key, func(tx store.Transaction) error {
		sqltx, _ := tx.SQL()

		if _, err := sqltx.ExecContext(ctx, "INSERT INTO business VALUES (?)", "one"); err != nil {
			return err
		}

		tx.Record().Data = []byte("uncommitted")

		return sentinel
	})

	if !errors.Is(err, sentinel) {
		t.Fatal(err)
	}

	if _, err = s.Get(ctx, key); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("journal escaped rollback: %v", err)
	}

	var count int

	if err = db.QueryRow("SELECT COUNT(*) FROM business").Scan(&count); err != nil || count != 0 {
		t.Fatalf("business escaped rollback: %d %v", count, err)
	}

	if err = s.Update(ctx, key, func(tx store.Transaction) error {
		sqltx, _ := tx.SQL()
		_, e := sqltx.ExecContext(ctx, "INSERT INTO business VALUES (?)", "two")
		tx.Record().Data = []byte("committed")

		return e
	}); err != nil {
		t.Fatal(err)
	}

	row, err := s.Get(ctx, key)

	if err != nil || string(row.Data) != "committed" {
		t.Fatalf("commit=%+v %v", row, err)
	}
}

func TestAtomicPublicationSharesWorkflowCommit(t *testing.T) {
	db, s := sqlDatabase(t)

	if _, err := db.Exec("CREATE TABLE published (id TEXT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}

	op := Op[string, string]("publisher", "publish", "v1", Atomic())
	w := MustDefine(
		"publication",
		"v1",
		func(b *Builder, in Ref[string]) Plan[string] { return Plan[string]{Result: CallTask(b, op, in)} },
	)
	binding := BindAtomic(op, func(tx Transaction, in string) (string, error) {
		sqltx, err := tx.SQL()
		if err != nil {
			return "", err
		}

		_, err = sqltx.ExecContext(tx.Context(), "INSERT INTO published VALUES (?)", in)

		return in, err
	})
	bus := memoryTransport.New()
	n, err := New(
		Config{
			Namespace:         "test",
			Service:           "publisher",
			Store:             s,
			Transport:         bus,
			Definitions:       []Definition{w},
			UnsafeDevelopment: true,
		},
		Provide("publisher", binding),
	)
	if err != nil {
		t.Fatal(err)
	}

	run, err := Start(context.Background(), n, w, Key{"tenant", "key"}, "workspace-1")
	if err != nil {
		t.Fatal(err)
	}

	if err = n.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}

	snap, err := run.Snapshot(context.Background())

	if err != nil || snap.State != Succeeded {
		t.Fatalf("%+v %v", snap, err)
	}

	var count int
	_ = db.QueryRow("SELECT COUNT(*) FROM published").Scan(&count)

	if count != 1 {
		t.Fatal(count)
	}

	if err = n.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}

	_ = db.QueryRow("SELECT COUNT(*) FROM published").Scan(&count)

	if count != 1 {
		t.Fatal("repeated publication")
	}
}

func TestStartAtomicRollsBackAndDoesNotPrepareIdempotentRetry(t *testing.T) {
	db, s := sqlDatabase(t)
	ctx := context.Background()

	if _, err := db.Exec("CREATE TABLE payment_requests (id TEXT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}

	op := Op[string, string]("one", "work", "v1", ReadOnly())
	w := MustDefine(
		"atomic-start",
		"v1",
		func(b *Builder, in Ref[string]) Plan[string] { return Plan[string]{Result: CallTask(b, op, in)} },
	)
	n, err := New(
		Config{
			Namespace:         "test",
			Service:           "one",
			Store:             s,
			Transport:         memoryTransport.New(),
			Definitions:       []Definition{w},
			UnsafeDevelopment: true,
		},
		Provide("one", Bind(op, func(_ Call, in string) (string, error) { return in, nil })),
	)
	if err != nil {
		t.Fatal(err)
	}

	key := Key{"tenant", "key"}
	aborted := errors.New("abort")
	calls := 0
	prepare := func(tx Transaction) error {
		calls++
		native, e := tx.SQL()
		if e != nil {
			return e
		}

		_, e = native.ExecContext(tx.Context(), "INSERT INTO payment_requests VALUES (?)", "id")

		return e
	}
	_, err = StartAtomic(ctx, n, w, key, "input", func(tx Transaction) error {
		if e := prepare(tx); e != nil {
			return e
		}

		return aborted
	})

	if !errors.Is(err, aborted) {
		t.Fatal(err)
	}

	var count int

	if err = db.QueryRow("SELECT COUNT(*) FROM payment_requests").Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}

	a, err := StartAtomic(ctx, n, w, key, "input", prepare)
	if err != nil {
		t.Fatal(err)
	}

	b, err := StartAtomic(ctx, n, w, key, "input", prepare)

	if err != nil || a.ID != b.ID || calls != 2 {
		t.Fatalf("idempotency err=%v calls=%d", err, calls)
	}
}

func TestSQLStoreContract(t *testing.T) {
	_, journal := sqlDatabase(t)
	storetest.CheckConditionalRead(
		t,
		context.Background(),
		journal,
		store.Key{Namespace: "contract", Service: "worker", Tenant: "t", Run: "conditional"},
	)

	storetest.Run(t, func(t *testing.T) store.Store { _, journal := sqlDatabase(t); return journal })
}

func TestAtomicHandlerIgnoredManagedFailureRollsBack(t *testing.T) {
	db, journal := sqlDatabase(t)

	if _, err := db.Exec("CREATE TABLE published (id TEXT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}

	op := Op[string, string]("publisher", "publish", "v1", Atomic())
	w := MustDefine(
		"atomic-guard",
		"v1",
		func(b *Builder, in Ref[string]) Plan[string] { return Plan[string]{Result: CallTask(b, op, in)} },
	)
	var held Transaction
	n, err := New(
		Config{
			Namespace:         "test",
			Service:           "publisher",
			Store:             journal,
			Transport:         memoryTransport.New(),
			Definitions:       []Definition{w},
			UnsafeDevelopment: true,
		},
		Provide("publisher", BindAtomic(op, func(tx Transaction, in string) (string, error) {
			held = tx
			native, err := tx.SQL()
			if err != nil {
				return "", err
			}

			if _, err = native.ExecContext(tx.Context(), "INSERT INTO published VALUES (?)", in); err != nil {
				return "", err
			}

			_, _ = Effect(
				tx.Call,
				"forbidden",
				AdapterFuncs[string, string]{ExecuteFunc: func(context.Context, Invocation, string) (string, error) {
					t.Error("remote effect inside SQL")

					return "", nil
				}},
				in,
			)

			return in, nil
		})),
	)
	if err != nil {
		t.Fatal(err)
	}

	run, err := Start(context.Background(), n, w, Key{"t", "k"}, "draft")
	if err != nil {
		t.Fatal(err)
	}

	if err = n.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}

	s, err := run.Snapshot(context.Background())

	if err != nil || s.State != RequiresAttention {
		t.Fatal(s, err)
	}

	var count int

	if err = db.QueryRow("SELECT COUNT(*) FROM published").Scan(&count); err != nil || count != 0 {
		t.Fatalf("escaped transaction: %d %v", count, err)
	}

	if _, err = held.SQL(); !errors.Is(err, ErrInvalidCall) {
		t.Fatalf("escaped SQL capability: %v", err)
	}
}

// StartAtomic must have the same managed-error boundary as BindAtomic/Local.
func TestStartAtomicIgnoredManagedErrorRollsBack(t *testing.T) {
	db, journal := sqlDatabase(t)
	ctx := context.Background()

	if _, err := db.Exec("CREATE TABLE accepted_requests (id TEXT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}

	op := Op[string, string]("starter", "work", "v1", ReadOnly())
	flow := MustDefine("atomic-accept", "v1", func(b *Builder, in Ref[string]) Plan[string] {
		return Plan[string]{Result: CallTask(b, op, in)}
	})
	node, err := New(
		Config{
			Namespace:         "test",
			Service:           "starter",
			Store:             journal,
			Transport:         memoryTransport.New(),
			Definitions:       []Definition{flow},
			UnsafeDevelopment: true,
		},
		Provide("starter", Bind(op, func(_ Call, in string) (string, error) { return in, nil })),
	)
	if err != nil {
		t.Fatal(err)
	}

	_, err = StartAtomic(ctx, node, flow, Key{"tenant", "request"}, "request", func(tx Transaction) error {
		sqltx, err := tx.SQL()
		if err != nil {
			return err
		}

		if _, err = sqltx.ExecContext(ctx, "INSERT INTO accepted_requests VALUES (?)", "request"); err != nil {
			return err
		}

		_, _ = Local(
			tx.Call,
			"nested",

			func(Transaction) (Unit, error) { t.Error("nested callback ran"); return Unit{}, nil },
		)

		return nil // Ignoring a forbidden managed operation must not allow a commit.
	})
	if err == nil {
		t.Error("accepted a request after an ignored managed-operation error")
	}

	var count int

	if e := db.QueryRow("SELECT COUNT(*) FROM accepted_requests").Scan(&count); e != nil {
		t.Fatal(e)
	}

	if count != 0 {
		t.Fatalf("business record escaped rollback: count=%d", count)
	}
}

func TestSQLReadinessIsReadOnlyAndChecksColumns(t *testing.T) {
	db, err := sql.Open("relay_test_sqlite", filepath.Join(t.TempDir(), "check.db"))
	if err != nil {
		t.Fatal(err)
	}

	defer db.Close()

	journal, err := sqlstore.New(db, sqlstore.SQLite)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	if err = journal.Check(ctx); err == nil {
		t.Fatal("absent schema passed readiness")
	}

	var count int

	if err = db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='relay_state'").Scan(&count); err != nil ||
		count != 0 {
		t.Fatalf("readiness performed DDL: %d %v", count, err)
	}

	if _, err = db.Exec("CREATE TABLE relay_state (namespace TEXT)"); err != nil {
		t.Fatal(err)
	}

	if err = journal.Check(ctx); err == nil {
		t.Fatal("missing columns passed readiness")
	}

	if _, err = db.Exec("DROP TABLE relay_state"); err != nil {
		t.Fatal(err)
	}

	storetest.CreateSchema(t, ctx, db, "store/sqlstore/schema/sqlite.sql")

	if err = journal.Check(ctx); err != nil {
		t.Fatal(err)
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	if err = journal.Check(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled readiness: %v", err)
	}
}

type stopOnClaim struct {
	cancel func(context.Context) error

	t *testing.T
}

func (o stopOnClaim) Attempt(ctx context.Context, _ AttemptInfo) (context.Context, func(error)) {
	if err := o.cancel(ctx); err != nil {
		o.t.Fatal(err)
	}

	return ctx, nil
}

func TestStopAfterClaimPreventsNewSQLWork(t *testing.T) {
	for _, mode := range []string{"local", "atomic"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			db, journal := sqlDatabase(t)

			if _, err := db.Exec("CREATE TABLE business (id INTEGER PRIMARY KEY)"); err != nil {
				t.Fatal(err)
			}

			write := func(tx Transaction, in int) (int, error) {
				sqltx, err := tx.SQL()
				if err != nil {
					return 0, err
				}

				_, err = sqltx.ExecContext(tx.Context(), "INSERT INTO business VALUES (?)", in)

				return in, err
			}
			op := Op[int, int]("svc", "write", "v1")
			binding := Bind(op, func(c Call, in int) (int, error) {
				return Local(c, "write", func(tx Transaction) (int, error) { return write(tx, in) })
			})

			if mode == "atomic" {
				op = Op[int, int]("svc", "write", "v1", Atomic())
				binding = BindAtomic(op, write)
			}

			done := Op[int, int]("svc", "done", "v1")
			w := MustDefine("cancel", "v1", func(b *Builder, in Ref[int]) Plan[int] {
				return Plan[int]{Result: CallTask(b, done, CallTask(b, op, in))}
			})
			n, err := New(Config{
				Namespace: "test", Service: "svc", Store: journal, Transport: memoryTransport.New(),
				UnsafeDevelopment: true, Definitions: []Definition{w},
			},
				Provide("svc", binding, Bind(done, func(_ Call, in int) (int, error) { return in, nil })))
			if err != nil {
				t.Fatal(err)
			}

			run, err := Start(ctx, n, w, Key{"t", "k"}, 1)
			if err != nil {
				t.Fatal(err)
			}

			n.cfg.Observer = stopOnClaim{run.Cancel, t}

			if err := n.Tick(ctx); err != nil {
				t.Fatal(err)
			}

			var count int

			if err := db.QueryRow("SELECT COUNT(*) FROM business").Scan(&count); err != nil || count != 0 {
				t.Fatalf("business rows=%d err=%v", count, err)
			}

			if s, err := run.Snapshot(ctx); err != nil || s.State != Cancelled {
				t.Fatalf("snapshot=%+v err=%v", s, err)
			}
		})
	}
}
