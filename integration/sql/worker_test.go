package integration

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/internal/storetest"
	"github.com/stremovskyy/relay/store"
)

func TestTenantAdmissionAcrossWriters(t *testing.T) {
	for _, tc := range databases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			db, journal := tc.open(t)
			storetest.CreateSchema(t, ctx, db, "../../store/sqlstore/schema/slots/"+tc.name+".sql")

			if err := journal.CheckTenantSlots(ctx); err != nil {
				t.Fatal(err)
			}

			op := relay.NewOperation[int, int](relay.NewService("worker"), "run").ReadOnly()
			flow := relay.MustDefine("job", "v1", func(b *relay.Builder, i relay.Ref[int]) relay.Plan[int] {
				return relay.Plan[int]{Result: relay.CallTask(b, op, i)}
			})
			ns := "cap-" + rand.Text()
			started, release := make(chan struct{}, 10), make(chan struct{})
			var active atomic.Int32
			binding := relay.NewService("worker", relay.Bind(op, func(c relay.Call, i int) (int, error) {
				if c.Tenant() == "a" {
					if active.Add(1) > 1 {
						t.Error("two replicas ran the same tenant")
					}

					defer active.Add(-1)

					started <- struct{}{}

					select {
					case <-release:
					case <-c.Context().Done():
						return 0, c.Context().Err()
					}
				}

				return i, nil
			}))
			worker := func() *relay.Node {
				cfg := tc.worker(t, ns, "worker")
				cfg.Concurrency = 1
				cfg.TenantConcurrency = 1
				cfg.PollInterval = 15 * time.Millisecond
				cfg.Lease = 300 * time.Millisecond
				cfg.Definitions = []relay.Definition{flow}
				n, err := relay.NewNode(cfg, binding)
				if err != nil {
					t.Fatal(err)
				}

				return n
			}
			first, second := worker(), worker()
			start := func(tenant string, i int) relay.Run[int] {
				r, err := flow.On(first).ForTenant(tenant).Submit(ctx, fmt.Sprint(i), i)
				if err != nil {
					t.Fatal(err)
				}

				return r
			}
			var runs []relay.Run[int]

			for i := range 9 {
				runs = append(runs, start("a", i))
			}

			defer serve(t, ctx, first)()

			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}

			defer serve(t, ctx, second)()

			// Keep A busy beyond the initial lease. B is behind two full Due pages.
			time.Sleep(450 * time.Millisecond)
			b := start("b", 42)

			if v, err := b.Wait(ctx); err != nil || v != 42 || len(started) != 0 {
				t.Fatalf("B starved or A exceeded limit: %d %v", v, err)
			}

			close(release)

			for i, r := range runs {
				if v, err := r.Wait(ctx); err != nil || v != i {
					t.Fatalf("A[%d]=%d %v", i, v, err)
				}

				s, err := r.Snapshot(ctx)

				if err != nil || s.Steps[flow.Definition().Result].Attempt != 1 {
					t.Fatalf("admission spent attempts: %+v %v", s, err)
				}
			}
		})
	}
}

func TestPruneAndListSQL(t *testing.T) {
	for _, tc := range databases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			cfg := tc.worker(t, "prune-"+rand.Text(), "worker")
			op := relay.NewOperation[int, int](relay.NewService("worker"), "work").ReadOnly()
			flow := relay.MustDefine("batch", "v1", func(b *relay.Builder, in relay.Ref[[]int]) relay.Plan[[]int] {
				return relay.Plan[[]int]{Result: relay.Each(b, op, in)}
			})
			cfg.Definitions = []relay.Definition{flow}
			worker, err := relay.NewNode(
				cfg,
				relay.NewService("worker", relay.Bind(op, func(c relay.Call, i int) (int, error) { return i, nil })),
			)
			if err != nil {
				t.Fatal(err)
			}

			defer serve(t, ctx, worker)()

			key := "key"
			r, err := flow.On(worker).ForTenant("tenant").Submit(ctx, key, make([]int, 67))
			if err != nil {
				t.Fatal(err)
			}

			if v, err := r.Wait(ctx); err != nil || len(v) != 67 {
				t.Fatalf("batch size %d err %v", len(v), err)
			}

			q := relay.RunQuery{Tenant: r.Tenant, Limit: 1, State: relay.Succeeded}
			page, err := worker.ListRuns(ctx, q)

			if err != nil || len(page.Runs) != 1 || page.Next.ID != r.ID {
				t.Fatal(page, err)
			}

			q.After = page.Next

			if p, err := worker.ListRuns(ctx, q); err != nil || len(p.Runs) > 0 {
				t.Fatal(p, err)
			}

			cutoff := time.UnixMilli(page.Runs[0].UpdatedAt + 1)
			time.Sleep(20 * time.Millisecond)

			if err := worker.Prune(ctx, r.Tenant, r.ID, cutoff); err != nil {
				t.Fatal(err)
			}

			if s, err := r.Status(ctx); err != nil || !s.Pruned || s.ItemsCompleted != 67 {
				t.Fatal(s, err)
			}

			if _, err := flow.On(worker).ForTenant("tenant").Submit(ctx, key, make([]int, 67)); !errors.Is(
				err,
				relay.ErrPruned,
			) {
				t.Fatal(err)
			}

			k := store.Key{Namespace: cfg.Namespace, Service: cfg.Service, Tenant: r.Tenant, Run: r.ID}

			if _, err := cfg.Store.ReadPage(ctx, k, 1); !errors.Is(err, store.ErrNotFound) {
				t.Fatal("stored pages remain", err)
			}
		})
	}
}

// A SQL write before shutdown must roll back with the interrupted result.
// The replacement may use the same unique business key exactly once.
func TestWorkerReplacementRollsBackAtomicWrite(t *testing.T) {
	for _, tc := range databases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			db, _ := tc.open(t)
			storetest.CreateSchema(t, ctx, db, "../../store/sqlstore/schema/slots/"+tc.name+".sql")

			if _, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS relay_test_handoffs (id VARCHAR(64) PRIMARY KEY)"); err != nil {
				t.Fatal(err)
			}

			ns := "replace-" + rand.Text()
			op := relay.NewOperation[int, int](relay.NewService("worker"), "save").Atomic()
			flow := relay.MustDefine("handoff", "v1", func(b *relay.Builder, in relay.Ref[int]) relay.Plan[int] {
				return relay.Plan[int]{Result: relay.CallTask(b, op, in)}
			})
			started := make(chan struct{})
			var calls atomic.Int32
			binding := relay.NewService("worker", relay.BindAtomic(op, func(tx relay.Transaction, i int) (int, error) {
				h, err := tx.SQL()
				if err != nil {
					return 0, err
				}

				q := "INSERT INTO relay_test_handoffs (id) VALUES (?)"

				if tc.name == "postgres" {
					q = "INSERT INTO relay_test_handoffs (id) VALUES ($1)"
				}

				if _, err = h.ExecContext(tx.Context(), q, tx.Call.RunID()); err != nil {
					return 0, err
				}

				if calls.Add(1) == 1 {
					close(started)
					<-tx.Context().Done()

					return 0, tx.Context().Err()
				}

				return i, nil
			}))
			worker := func() *relay.Node {
				cfg := tc.worker(t, ns, "worker")
				cfg.Definitions = []relay.Definition{flow}
				cfg.DrainTimeout = 30 * time.Millisecond
				cfg.MaxAttempts = 1
				cfg.TenantConcurrency = 1
				cfg.PollInterval = 10 * time.Millisecond
				n, err := relay.NewNode(cfg, binding)
				if err != nil {
					t.Fatal(err)
				}

				return n
			}
			old, next := worker(), worker()
			run, err := flow.On(old).ForTenant("a").Submit(ctx, "k", 42)
			if err != nil {
				t.Fatal(err)
			}

			stop := serve(t, ctx, old)

			select {
			case <-started:
			case <-ctx.Done():
				stop()

				t.Fatal(ctx.Err())
			}

			stop()
			defer serve(t, ctx, next)()

			if value, err := run.Wait(ctx); err != nil || value != 42 || calls.Load() != 2 {
				t.Fatalf("value=%d calls=%d err=%v", value, calls.Load(), err)
			}
		})
	}
}
