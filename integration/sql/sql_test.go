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
	"github.com/stremovskyy/relay/internal/storetest"
	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/store/sqlstore"
)

func TestWriterLockAndRollback(t *testing.T) {
	for _, tc := range []struct {
		name, driver, env string
		dialect           sqlstore.Dialect
	}{{"mysql", "mysql", "MYSQL_DSN", sqlstore.MySQL}, {"postgres", "pgx", "POSTGRES_DSN", sqlstore.PostgreSQL}} {
		t.Run(tc.name, func(t *testing.T) {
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

			defer db.Close()

			db.SetMaxOpenConns(16)
			journal, err := sqlstore.New(db, tc.dialect)
			if err != nil {
				t.Fatal(err)
			}

			storetest.CreateSchema(t, ctx, db, "../../store/sqlstore/schema/"+tc.name+".sql")
			key := store.Key{
				Namespace: "integration",
				Service:   "test",
				Tenant:    "t",
				Run:       time.Now().Format("20060102150405.000000000"),
			}

			if err = journal.Update(ctx, key, func(tx store.Transaction) error { tx.Record().Data = []byte("0"); return nil }); err != nil {
				t.Fatal(err)
			}

			var wg sync.WaitGroup
			errs := make(chan error, 20)

			for i := 0; i < 20; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()

					errs <- journal.Update(ctx, key, func(tx store.Transaction) error {
						var n int

						if err := json.Unmarshal(tx.Record().Data, &n); err != nil {
							return err
						}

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
