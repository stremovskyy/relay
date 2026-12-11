package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/internal/storetest"
	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/store/sqlstore"
)

func registered[I, O any](t testing.TB, node *relay.Node, flow relay.Workflow[I, O]) relay.WorkflowClient[I, O] {
	t.Helper()
	client, err := relay.Register(node, flow)
	if err != nil {
		t.Fatal(err)
	}

	return client
}

type database struct {
	name, driver, env string
	dialect           sqlstore.Dialect
}

var databases = []database{
	{"mysql", "mysql", "MYSQL_DSN", sqlstore.MySQL},
	{"postgres", "pgx", "POSTGRES_DSN", sqlstore.PostgreSQL},
}

func (tc database) open(t testing.TB) (*sql.DB, *sqlstore.Store) {
	t.Helper()
	dsn := os.Getenv(tc.env)

	if dsn == "" {
		t.Skip("set " + tc.env + " for real database integration")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, err := sql.Open(tc.driver, dsn)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { db.Close() })

	db.SetMaxOpenConns(16)
	journal, err := sqlstore.New(db, tc.dialect)
	if err != nil {
		t.Fatal(err)
	}

	storetest.CreateSchema(t, ctx, db, "../../store/sqlstore/schema/"+tc.name+".sql")

	return db, journal
}

func TestWriterLockAndRollback(t *testing.T) {
	for _, tc := range databases {
		t.Run(tc.name, func(t *testing.T) {
			_, journal := tc.open(t)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			key := store.Key{
				Namespace: "integration" + time.Now().Format("20060102150405.000000000"),
				Service:   "test",
				Tenant:    "t",
				Run:       "counter",
			}
			paged := key
			paged.Run = "paged"
			storetest.CheckPages(t, ctx, journal, paged)
			conditional := key
			conditional.Run = "conditional"
			storetest.CheckConditionalRead(t, ctx, journal, conditional)
			storetest.CheckBatch(t, ctx, journal, key)
			storetest.CheckClaim(t, ctx, journal, key)
			// Race the initial insert as well as subsequent row locks.
			var wg sync.WaitGroup
			errs := make(chan error, 20)

			for i := 0; i < 20; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()

					errs <- journal.Update(ctx, key, func(tx store.Transaction) error {
						var n int

						if tx.Record().Revision != 0 {
							if err := json.Unmarshal(tx.Record().Data, &n); err != nil {
								return err
							}
						}

						tx.Record().WakeAt = tx.Now().UnixMilli()
						n++
						tx.Record().Data, _ = json.Marshal(n)

						return nil
					})
				}()
			}

			wg.Wait()
			close(errs)

			for e := range errs {
				if e != nil {
					t.Fatal(e)
				}
			}

			row, err := journal.Get(ctx, key)

			if err != nil || string(row.Data) != "20" {
				t.Fatal(string(row.Data), err)
			}

			due, err := journal.Due(ctx, key.Namespace, key.Service, 10)

			if err != nil || len(due) != 1 || due[0] != key || row.Revision != 20 {
				t.Fatalf("due=%v revision=%d err=%v", due, row.Revision, err)
			}

			aborted := errors.New("rollback")

			if err = journal.Update(ctx, key, func(tx store.Transaction) error { tx.Record().Data = []byte("99"); return aborted }); !errors.Is(
				err,
				aborted,
			) {
				t.Fatal(err)
			}

			row, err = journal.Get(ctx, key)

			if err != nil || string(row.Data) != "20" {
				t.Fatal("rollback failed", err)
			}
		})
	}
}

func TestClaimSkipsBusyRun(t *testing.T) {
	for _, tc := range databases {
		t.Run(tc.name, func(t *testing.T) {
			_, journal := tc.open(t)
			ctx := t.Context()
			key := store.Key{
				Namespace: "claim",
				Service:   "queue",
				Tenant:    "t",
				Run:       time.Now().Format("150405.000000000"),
			}

			if err := journal.Update(ctx, key, func(tx store.Transaction) error {
				tx.Record().Data = []byte("pending")
				tx.Record().WakeAt = 1

				return nil
			}); err != nil {
				t.Fatal(err)
			}

			calls := 0

			claim := func(tx store.Transaction) error { calls++; tx.Record().WakeAt = store.Idle; return nil }
			// A second connection must skip the lock while the first still holds it.
			err := journal.Update(ctx, key, func(store.Transaction) error {
				quick, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()

				return journal.UpdateDue(quick, key, claim)
			})

			if err != nil || calls != 0 {
				t.Fatal("blocked or double claimed", calls, err)
			}

			if err := journal.UpdateDue(ctx, key, claim); err != nil || calls != 1 {
				t.Fatal("lost work after unlock", calls, err)
			}
		})
	}
}
