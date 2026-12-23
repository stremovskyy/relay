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

		tx.AppendPage([]byte("staged"))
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

	if err = db.QueryRow("SELECT COUNT(*) FROM relay_pages").Scan(&count); err != nil || count != 0 {
		t.Fatal("pages escaped rollback", count, err)
	}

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

	publisher := NewService("publisher")
	op := NewOperation[string, string](
		publisher,
		"publish",
	).BindAtomic(func(tx Transaction, in string) (string, error) {
		sqltx, err := tx.SQL()
		if err != nil {
			return "", err
		}

		_, err = sqltx.ExecContext(tx.Context(), "INSERT INTO published VALUES (?)", in)

		return in, err
	})
	w := MustDefine(
		"publication",
		"v1",
		func(b *Builder, in Ref[string]) Plan[string] { return Plan[string]{Result: CallTask(b, op, in)} },
	)
	bus := memoryTransport.New()
	n, err := NewNode(Config{
		Namespace:         "test",
		Service:           "publisher",
		Store:             s,
		Transport:         bus,
		Definitions:       []Definition{w},
		UnsafeDevelopment: true,
	}).Service(publisher).Build()
	if err != nil {
		t.Fatal(err)
	}

	run, err := registered(t, n, w).ForTenant("tenant").
		WithKey("key").
		WithInput("workspace-1").
		Submit(context.Background())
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

func TestSubmitAtomicRollsBackAndDoesNotPrepareIdempotentRetry(t *testing.T) {
	db, s := sqlDatabase(t)
	ctx := context.Background()

	if _, err := db.Exec("CREATE TABLE payment_requests (id TEXT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}

	op := NewOperation[string, string]("one", "work").ReadOnly()
	w := MustDefine(
		"atomic-start",
		"v1",
		func(b *Builder, in Ref[string]) Plan[string] { return Plan[string]{Result: CallTask(b, op, in)} },
	)
	oneService := NewService("one")
	op.On(oneService).Bind(func(_ Call, in string) (string, error) { return in, nil })
	n, err := NewNode(Config{
		Namespace:         "test",
		Service:           "one",
		Store:             s,
		Transport:         memoryTransport.New(),
		Definitions:       []Definition{w},
		UnsafeDevelopment: true,
	}).Service(oneService).Build()
	if err != nil {
		t.Fatal(err)
	}

	key := "key"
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
	request := registered(t, n, w).ForTenant("tenant").WithKey(key).WithInput("input")
	_, err = request.SubmitAtomic(ctx, func(tx Transaction) error {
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

	a, err := request.SubmitAtomic(ctx, prepare)
	if err != nil {
		t.Fatal(err)
	}

	b, err := request.SubmitAtomic(ctx, prepare)

	if err != nil || a.ID != b.ID || calls != 2 {
		t.Fatalf("idempotency err=%v calls=%d", err, calls)
	}
}

func TestSQLStoreContract(t *testing.T) {
	storetest.Run(t, func(t *testing.T) storetest.Journal { _, journal := sqlDatabase(t); return journal })
}

func TestAtomicHandlerIgnoredManagedFailureRollsBack(t *testing.T) {
	db, journal := sqlDatabase(t)

	if _, err := db.Exec("CREATE TABLE published (id TEXT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}

	op := NewOperation[string, string]("publisher", "publish").Atomic()
	w := MustDefine(
		"atomic-guard",
		"v1",
		func(b *Builder, in Ref[string]) Plan[string] { return Plan[string]{Result: CallTask(b, op, in)} },
	)
	var held Transaction
	publisherService := NewService("publisher")
	op.On(publisherService).BindAtomic(func(tx Transaction, in string) (string, error) {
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
	})
	n, err := NewNode(Config{
		Namespace:         "test",
		Service:           "publisher",
		Store:             journal,
		Transport:         memoryTransport.New(),
		Definitions:       []Definition{w},
		UnsafeDevelopment: true,
	}).Service(publisherService).Build()
	if err != nil {
		t.Fatal(err)
	}

	run, err := registered(t, n, w).ForTenant("t").WithKey("k").WithInput("draft").Submit(context.Background())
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

// SubmitAtomic must have the same managed-error boundary as BindAtomic/Local.
func TestSubmitAtomicIgnoredManagedErrorRollsBack(t *testing.T) {
	db, journal := sqlDatabase(t)
	ctx := context.Background()

	if _, err := db.Exec("CREATE TABLE accepted_requests (id TEXT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}

	op := NewOperation[string, string]("starter", "work").ReadOnly()
	flow := MustDefine("atomic-accept", "v1", func(b *Builder, in Ref[string]) Plan[string] {
		return Plan[string]{Result: CallTask(b, op, in)}
	})
	starterService := NewService("starter")
	op.On(starterService).Bind(func(_ Call, in string) (string, error) { return in, nil })
	node, err := NewNode(Config{
		Namespace:         "test",
		Service:           "starter",
		Store:             journal,
		Transport:         memoryTransport.New(),
		Definitions:       []Definition{flow},
		UnsafeDevelopment: true,
	}).Service(starterService).Build()
	if err != nil {
		t.Fatal(err)
	}

	request := registered(t, node, flow).ForTenant("tenant").WithKey("request").WithInput("request")
	_, err = request.SubmitAtomic(ctx, func(tx Transaction) error {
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
			svc := NewService("svc")
			op := NewOperation[int, int](svc, "write")
			if mode == "atomic" {
				op.BindAtomic(write)
			} else {
				op.Bind(func(c Call, in int) (int, error) {
					return Local(c, "write", func(tx Transaction) (int, error) { return write(tx, in) })
				})
			}

			done := NewOperation(svc, "done", Func(func(in int) int { return in }))
			w := MustDefine("cancel", "v1", func(b *Builder, in Ref[int]) Plan[int] {
				return Plan[int]{Result: CallTask(b, done, CallTask(b, op, in))}
			})
			n, err := NewNode(Config{
				Namespace: "test", Service: "svc", Store: journal, Transport: memoryTransport.New(),
				UnsafeDevelopment: true, Definitions: []Definition{w},
			}).Service(svc).Build()
			if err != nil {
				t.Fatal(err)
			}

			run, err := registered(t, n, w).ForTenant("t").WithKey("k").WithInput(1).Submit(ctx)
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

func TestLocalReplayAndTypeConflict(t *testing.T) {
	ctx := context.Background()
	_, journal := sqlDatabase(t)
	op := NewOperation[int, int]("worker", "save")
	w := MustDefine("checkpoint", "v1", func(b *Builder, in Ref[int]) Plan[int] {
		return Plan[int]{Result: CallTask(b, op, in)}
	})
	calls := 0
	save := func(Transaction) (int, error) {
		calls++

		return 42, nil
	}
	handler := func(call Call, _ int) (int, error) {
		for range 2 {
			got, err := Local(call, "save", save)

			if err != nil || got != 42 {
				t.Errorf("local result = %d, err = %v", got, err)
			}
		}

		// A changed result type must park the step even if the handler ignores the error.
		_, _ = Local(call, "save", func(Transaction) (string, error) {
			t.Error("conflicting callback ran")

			return "", nil
		})

		return 42, nil
	}
	workerService := NewService("worker")
	op.On(workerService).Bind(handler)
	c := newCluster(t, []Definition{w}, workerService)
	n := c.nodes[0]
	n.cfg.Store = journal
	run, err := registered(t, n, w).ForTenant("tenant").WithKey("key").WithInput(1).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 1)
	s, err := run.Snapshot(ctx)

	if err != nil || s.State != RequiresAttention || s.Code != "local_effect_state_conflict" {
		t.Errorf("expected immediate attention for incompatible checkpoint, got %+v, err = %v", s, err)
	}

	// Submit, claim, one local checkpoint and completion.
	row, err := journal.Get(ctx, n.key(run.Tenant, run.ID))

	if err != nil || calls != 1 || row.Revision != 4 {
		t.Fatalf("calls = %d, revision = %d, err = %v", calls, row.Revision, err)
	}
}

func TestResultBatchRollsBackAllSQLWritesOnFailure(t *testing.T) {
	db, journal := sqlDatabase(t)
	ctx := context.Background()
	var changes []store.Change

	for _, id := range []string{"first", "second"} {
		key := store.Key{Namespace: "ns", Service: "worker", Tenant: "tenant", Run: id}

		if err := journal.Update(ctx, key, func(tx store.Transaction) error {
			tx.Record().Data = []byte("old")

			return nil
		}); err != nil {
			t.Fatal(err)
		}

		changes = append(changes, store.Change{Key: key, Apply: func(tx store.Transaction) error {
			tx.AppendPage([]byte("result"))
			tx.Record().Data = []byte("done")

			return nil
		}})
	}

	if _, err := db.Exec(`CREATE TRIGGER fail_second BEFORE UPDATE ON relay_state
		WHEN NEW.run_id='second' BEGIN SELECT RAISE(ABORT,'injected write failure'); END`); err != nil {
		t.Fatal(err)
	}

	if err := journal.UpdateBatch(ctx, changes); err == nil {
		t.Fatal("accepted failed write")
	}

	for _, c := range changes {
		row, err := journal.Get(ctx, c.Key)

		if err != nil || row.Revision != 1 || row.PageCount != 0 || string(row.Data) != "old" {
			t.Fatal(row, err)
		}
	}

	var count int

	if err := db.QueryRow("SELECT COUNT(*) FROM relay_pages").Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}

	if _, err := db.Exec("DROP TRIGGER fail_second"); err != nil {
		t.Fatal(err)
	}

	if err := journal.UpdateBatch(ctx, changes); err != nil {
		t.Fatal(err)
	}

	// This database uses a single connection. changes() counts only the
	// last DML statement, so two separate UPDATEs would report one.
	if err := db.QueryRow("SELECT changes()").Scan(&count); err != nil || count != len(changes) {
		t.Fatalf("last UPDATE changed %d rows: %v", count, err)
	}
}

func TestSQLInvalidStore(t *testing.T) {
	db, _ := sqlDatabase(t)

	if _, err := sqlstore.New(nil, sqlstore.SQLite); err == nil {
		t.Fatal("accepted nil writer")
	}

	if _, err := sqlstore.New(db, "unknown"); err == nil {
		t.Fatal("accepted unsupported dialect")
	}
}

func TestSQLCanceledQueries(t *testing.T) {
	_, s := sqlDatabase(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if rows, err := s.ScanRuns(ctx, store.RunScan{Limit: 1}); !errors.Is(err, context.Canceled) || len(rows) != 0 {
		t.Fatalf("canceled scan: %v, %v", rows, err)
	}

	changes := []store.Change{{Apply: func(store.Transaction) error {
		t.Fatal("canceled batch invoked callback")

		return nil
	}}}

	if err := s.UpdateBatch(ctx, changes); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled batch", err)
	}
}

func TestSQLInvalidLeasesRollBackRun(t *testing.T) {
	db, s := sqlDatabase(t)
	ctx := context.Background()
	key := store.Key{Namespace: "test", Service: "worker", Tenant: "a", Run: "run"}
	update := func(tx store.Transaction) error {
		tx.Record().Data = []byte("claimed")

		return s.UpdateSlots(ctx, tx, func(map[string]int64) error {
			t.Fatal("slot callback received invalid leases")

			return nil
		})
	}

	if err := s.Update(ctx, key, update); err == nil {
		t.Fatal("accepted missing slots table")
	}

	storetest.CreateSchema(t, ctx, db, "store/sqlstore/schema/slots/sqlite.sql")
	_, err := db.Exec("INSERT INTO relay_slots (namespace,service,tenant,leases) VALUES (?,?,?,'null')",
		key.Namespace, key.Service, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}

	if err := s.Update(ctx, key, update); err == nil || err.Error() != "relay/sqlstore: invalid tenant leases" {
		t.Fatal("invalid leases", err)
	}

	if _, err := s.Get(ctx, key); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("run survived a failed slot claim", err)
	}
}

func TestSQLBatchCannotChangeTenantSlots(t *testing.T) {
	db, s := sqlDatabase(t)
	ctx := context.Background()
	storetest.CreateSchema(t, ctx, db, "store/sqlstore/schema/slots/sqlite.sql")
	key := store.Key{Namespace: "test", Service: "worker", Tenant: "a", Run: "run"}

	if err := s.Update(ctx, key, func(tx store.Transaction) error {
		tx.Record().Data = []byte("idle")

		return nil
	}); err != nil {
		t.Fatal(err)
	}

	changes := []store.Change{{Key: key, Apply: func(tx store.Transaction) error {
		tx.Record().Data = []byte("claimed")

		return s.UpdateSlots(ctx, tx, func(map[string]int64) error {
			t.Fatal("batch admitted a tenant slot")

			return nil
		})
	}}}

	if err := s.UpdateBatch(ctx, changes); err != nil || !errors.Is(changes[0].Err, store.ErrNoSQL) {
		t.Fatalf("batch: %v, change: %v", err, changes[0].Err)
	}

	if row, err := s.Get(ctx, key); err != nil || string(row.Data) != "idle" {
		t.Fatalf("rejected claim changed the run: %v, %v", row, err)
	}
}
