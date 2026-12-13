package sql

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/internal/storetest"
)

func TestConfiguration(t *testing.T) {
	cfg := Config{Namespace: "orders"}

	if _, err := New(nil, MySQL, cfg); err == nil {
		t.Fatal("missing database accepted")
	}

	if _, err := New(new(sql.DB), Dialect("sqlite"), cfg); err == nil {
		t.Fatal("unsupported dialect accepted")
	}

	for _, bad := range []Config{{}, {Namespace: "a/b"}, {Namespace: "test", PollInterval: -1}, {Namespace: "test", Lease: time.Nanosecond}} {
		if _, err := New(new(sql.DB), PostgreSQL, bad); err == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}

	for _, lease := range []time.Duration{0, 17 * time.Second} {
		cfg.Lease = lease
		q, err := New(new(sql.DB), MySQL, cfg)
		if err != nil {
			t.Fatal(err)
		}

		want := lease

		if want == 0 {
			want = 3 * time.Second
		}

		if q.cfg.Lease != want {
			t.Fatalf("delivery lease %v, want %v", q.cfg.Lease, want)
		}
	}
}

func TestTransport(t *testing.T) {
	for _, tc := range []struct {
		dialect     Dialect
		driver, env string
	}{{MySQL, "mysql", "MYSQL_DSN"}, {PostgreSQL, "pgx", "POSTGRES_DSN"}} {
		t.Run(string(tc.dialect), func(t *testing.T) {
			dsn := os.Getenv(tc.env)

			if dsn == "" {
				t.Skip("set " + tc.env + " for a disposable database")
			}

			db, err := sql.Open(tc.driver, dsn)
			if err != nil {
				t.Fatal(err)
			}

			defer db.Close()

			// Acceptance must be able to publish an ACK on this same pool.
			db.SetMaxOpenConns(1)
			storetest.CreateSchema(t, t.Context(), db, "schema/"+string(tc.dialect)+".sql")
			newQueue := func(t *testing.T, lease time.Duration) *Transport {
				t.Helper()
				q, err := New(
					db,
					tc.dialect,
					Config{Namespace: "test-" + rand.Text(), Lease: lease, PollInterval: 5 * time.Millisecond},
				)
				if err != nil {
					t.Fatal(err)
				}

				if err := q.Check(t.Context()); err != nil {
					t.Fatal(err)
				}

				return q
			}

			t.Run("interrupted acceptance", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 7*time.Second)
				defer cancel()

				q := newQueue(t, 0)

				if err := q.Publish(ctx, "worker", []byte("pending")); err != nil {
					t.Fatal(err)
				}

				// The first receiver disappears after claim, before acceptance.
				first, ok, err := q.queue.claim(ctx, "worker")

				if err != nil || !ok {
					t.Fatalf("first claim %v: %v", ok, err)
				}

				assertEmpty(t, ctx, q, "worker")
				time.Sleep(3 * time.Second)
				next, ok, err := q.queue.claim(ctx, "worker")

				if err != nil || !ok || next.id != first.id || next.attempt != first.attempt+1 {
					t.Fatalf("replacement claim %+v: %v", next, err)
				}

				if err := q.queue.remove(ctx, next); err != nil {
					t.Fatal(err)
				}
			})
			t.Run("retry and routing", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()

				q := newQueue(t, 50*time.Millisecond)
				data := []byte{0, 255, 42}

				for range 2 {
					if err := q.Publish(ctx, "worker", data); err != nil {
						t.Fatal(err)
					}
				}

				assertEmpty(t, ctx, q, "Worker")
				assertEmpty(t, ctx, newQueue(t, time.Second), "worker")

				calls := 0
				receiver, stop := context.WithCancel(ctx)
				defer stop()

				err := q.Consume(receiver, "worker", func(ctx context.Context, body []byte) error {
					if !bytes.Equal(body, data) {
						t.Fatalf("wrong body: %x", body)
					}

					calls++

					if calls == 1 {
						return errors.New("transient failure")
					}

					if err := q.Publish(ctx, "origin", []byte("ack")); err != nil {
						t.Fatal(err)
					}

					stop()

					return nil
				})

				if err != nil || calls != 2 {
					t.Fatalf("calls=%d err=%v", calls, err)
				}

				found, err := q.deliver(ctx, "origin", func(_ context.Context, body []byte) error {
					if string(body) != "ack" {
						t.Fatalf("wrong ACK: %x", body)
					}

					return nil
				})

				if !found || err != nil {
					t.Fatalf("ACK found=%v err=%v", found, err)
				}
			})

			t.Run("competing receivers and replay", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()

				db.SetMaxOpenConns(8)
				defer db.SetMaxOpenConns(1)

				q := newQueue(t, time.Minute)
				var calls atomic.Int32
				accept := func(context.Context, []byte) error {
					calls.Add(1)

					return nil
				}

				for round := int32(1); round <= 2; round++ {
					// A fresh publication after acceptance can recover a lost ACK.
					if err := q.Publish(ctx, "worker", []byte("same envelope")); err != nil {
						t.Fatal(err)
					}

					var group sync.WaitGroup

					for range 8 {
						group.Go(func() {
							if _, err := q.deliver(ctx, "worker", accept); err != nil {
								t.Error(err)
							}
						})
					}

					group.Wait()

					if calls.Load() != round {
						t.Fatalf("round %d: received %d times", round, calls.Load())
					}
				}
			})

			t.Run("stale receiver", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()

				q := newQueue(t, time.Minute)
				data := []byte("work")

				if err := q.Publish(ctx, "worker", data); err != nil {
					t.Fatal(err)
				}

				var id int64
				query := "SELECT id FROM relay_messages WHERE namespace=?"

				if tc.dialect == PostgreSQL {
					query = "SELECT id FROM relay_messages WHERE namespace=$1"
				}

				if err := db.QueryRowContext(ctx, query, q.cfg.Namespace).Scan(&id); err != nil {
					t.Fatal(err)
				}

				expire := func() {
					if _, err := db.ExecContext(ctx, fmt.Sprintf("UPDATE relay_messages SET available_at=CURRENT_TIMESTAMP WHERE id=%d", id)); err != nil {
						t.Fatal(err)
					}
				}

				deliver(t, ctx, q, func(ctx context.Context, _ []byte) error {
					if err := q.Publish(ctx, "worker", data); err != nil {
						t.Fatal(err)
					}

					assertEmpty(t, ctx, q, "worker")
					expire()
					deliver(t, ctx, q, func(context.Context, []byte) error { return errors.New("retry") })

					return nil
				})
				// Attempt one completed after attempt two had claimed the row.
				expire()
				deliver(t, ctx, q, func(context.Context, []byte) error { return nil })
				assertEmpty(t, ctx, q, "worker")
			})

			t.Run("unauthorized", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()

				q := newQueue(t, time.Minute)

				if err := q.Publish(ctx, "worker", []byte("invalid")); err != nil {
					t.Fatal(err)
				}

				deliver(t, ctx, q, func(context.Context, []byte) error { return relay.ErrUnauthorized })
				assertEmpty(t, ctx, q, "worker")
				var count int
				query := "SELECT COUNT(*) FROM relay_messages WHERE namespace=? AND available_at IS NULL"

				if tc.dialect == PostgreSQL {
					query = "SELECT COUNT(*) FROM relay_messages WHERE namespace=$1 AND available_at IS NULL"
				}

				if err := db.QueryRowContext(ctx, query, q.cfg.Namespace).Scan(&count); err != nil || count != 1 {
					t.Fatalf("parked=%d err=%v", count, err)
				}
			})
		})
	}
}

func assertEmpty(t *testing.T, ctx context.Context, q *Transport, service string) {
	t.Helper()
	found, err := q.deliver(ctx, service, func(context.Context, []byte) error {
		t.Fatal("unexpected delivery")

		return nil
	})

	if found || err != nil {
		t.Fatalf("found=%v err=%v", found, err)
	}
}

func deliver(t *testing.T, ctx context.Context, q *Transport, accept func(context.Context, []byte) error) {
	t.Helper()
	found, err := q.deliver(ctx, "worker", accept)

	if !found || err != nil {
		t.Fatalf("found=%v err=%v", found, err)
	}
}
