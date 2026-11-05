package integration

import (
	"context"
	"crypto/rand"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stremovskyy/relay"
	relaysql "github.com/stremovskyy/relay/adapters/sql"
	"github.com/stremovskyy/relay/internal/storetest"
	"github.com/stremovskyy/relay/security"
)

var testKey = []byte(rand.Text() + rand.Text())

func (tc database) worker(t testing.TB, namespace, service string, peers ...string) relay.Config {
	t.Helper()
	db, journal := tc.open(t)
	storetest.CreateSchema(t, t.Context(), db, "../../adapters/sql/schema/"+tc.name+".sql")
	queue, err := relaysql.New(db, tc.dialect, relaysql.Config{Namespace: namespace})
	if err != nil {
		t.Fatal(err)
	}

	trusted := make(map[string]map[string][]byte)

	for _, name := range peers {
		trusted[name] = map[string][]byte{"test": testKey}
	}

	auth, err := security.NewHMAC(service, "test", testKey, trusted)
	if err != nil {
		t.Fatal(err)
	}

	return relay.Config{Namespace: namespace, Service: service, Store: journal, Transport: queue, Auth: auth}
}

func serve(t *testing.T, ctx context.Context, n *relay.Node) func() {
	t.Helper()

	if err := n.Start(ctx); err != nil {
		t.Fatal(err)
	}

	return func() {
		if err := n.Stop(); err != nil {
			t.Error(err)
		}
	}
}

func TestSQLTransportRecovery(t *testing.T) {
	for _, tc := range databases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			const service = "worker"
			wait := relay.NewOperation[int, int](service, "wait").ReadOnly()
			save := relay.NewOperation[int, int](service, "save").Atomic()
			flow := relay.MustDefine("approval", "v1", func(b *relay.Builder, in relay.Ref[int]) relay.Plan[int] {
				approved := relay.CallTask(b, wait, in)

				return relay.Plan[int]{Result: relay.CallTask(b, save, approved)}
			})
			var saves atomic.Int32
			binding := relay.NewService(service)
			wait.On(binding).Bind(func(c relay.Call, _ int) (int, error) {
				return relay.Await[int](c, "approved", time.Hour)
			})
			save.On(binding).BindAtomic(func(tx relay.Transaction, v int) (int, error) {
				db, err := tx.SQL()
				if err != nil {
					return 0, err
				}

				saves.Add(1)
				var one int
				err = db.QueryRowContext(tx.Context(), "SELECT 1").Scan(&one)

				return v + one, err
			})
			ns := "local-" + rand.Text()
			cfg := tc.worker(t, ns, service)
			cfg.Definitions = []relay.Definition{flow}
			client, err := relay.NewClient(cfg)
			if err != nil {
				t.Fatal(err)
			}

			requests := registered(t, client, flow).ForTenant("tenant").WithKey("request")
			run, err := requests.WithInput(1).Submit(ctx)
			if err != nil {
				t.Fatal(err)
			}

			first, err := relay.NewNode(cfg).Service(binding).Build()
			if err != nil {
				t.Fatal(err)
			}

			if err := first.Tick(ctx); err != nil {
				t.Fatal(err)
			}

			status, err := run.Status(ctx)

			if err != nil || status.State != relay.Reconciling {
				t.Fatalf("before restart: %+v, %v", status, err)
			}

			// Two new workers with independent connection pools must recover
			// the same run. Signal is committed by a separate client.
			for range 2 {
				cfg = tc.worker(t, ns, service)
				cfg.Definitions = []relay.Definition{flow}
				cfg.PollInterval = 10 * time.Millisecond
				worker, err := relay.NewNode(cfg).Service(binding).Build()
				if err != nil {
					t.Fatal(err)
				}

				defer serve(t, ctx, worker)()
			}

			step := flow.Definition().Nodes[0].ID

			for range 2 {
				if err := client.Signal(ctx, run.Tenant, run.ID, step, "approved", "event", 41); err != nil {
					t.Fatal(err)
				}
			}

			got, err := run.Wait(ctx)

			if err != nil || got != 42 || saves.Load() != 1 {
				t.Fatalf("result=%d calls=%d err=%v", got, saves.Load(), err)
			}

			again, err := requests.WithInput(1).Submit(ctx)

			if err != nil || again.ID != run.ID {
				t.Fatalf("replay=%s, err=%v", again.ID, err)
			}

			if _, err := requests.WithInput(2).Submit(ctx); !errors.Is(err, relay.ErrConflict) {
				t.Fatalf("conflicting replay: %v", err)
			}
		})
	}
}

func TestSQLTransportRecoversDistributedOutbox(t *testing.T) {
	for _, tc := range databases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			ns := "outbox-" + rand.Text()
			a := relay.NewOperation[int, int]("first", "double").ReadOnly()
			b := relay.NewOperation[int, int]("last", "increment").ReadOnly()
			flow := relay.MustDefine("distributed", "v1", func(p *relay.Builder, in relay.Ref[int]) relay.Plan[int] {
				doubled := relay.CallTask(p, a, in)

				return relay.Plan[int]{Result: relay.CallTask(p, b, doubled)}
			})
			first := tc.worker(t, ns, "first", "last")
			first.Definitions = []relay.Definition{flow}
			firstBinding := relay.NewService("first")
			a.On(firstBinding).Bind(func(_ relay.Call, v int) (int, error) { return v * 2, nil })
			origin, err := relay.NewNode(first).Service(firstBinding).Build()
			if err != nil {
				t.Fatal(err)
			}

			run, err := registered(t, origin, flow).ForTenant("t").WithKey("k").WithInput(20).Submit(ctx)
			if err != nil {
				t.Fatal(err)
			}

			// Queue work before the receiver starts, then replace the sender.
			if err := origin.Tick(ctx); err != nil {
				t.Fatal(err)
			}

			page, err := run.InspectPage(ctx, relay.InspectOptions{})

			if err != nil || page.OutboxPending == 0 {
				t.Fatalf("expected unacknowledged work: %+v, %v", page, err)
			}

			first = tc.worker(t, ns, "first", "last")
			first.Definitions = []relay.Definition{flow}
			restarted, err := relay.NewNode(first).Service(firstBinding).Build()
			if err != nil {
				t.Fatal(err)
			}

			defer serve(t, ctx, restarted)()

			last := tc.worker(t, ns, "last", "first")
			last.Definitions = first.Definitions
			var calls atomic.Int32
			lastService := relay.NewService("last")
			b.On(lastService).Bind(func(_ relay.Call, v int) (int, error) {
				calls.Add(1)

				return v + 1, nil
			})
			receiver, err := relay.NewNode(last).Service(lastService).Build()
			if err != nil {
				t.Fatal(err)
			}

			defer serve(t, ctx, receiver)()

			got, err := run.Wait(ctx)

			if err != nil || got != 41 {
				t.Fatalf("result=%d err=%v", got, err)
			}

			// Wait can observe main success before the final ACK.
			for _, node := range []*relay.Node{restarted, receiver} {
				for {
					view, err := node.InspectPage(ctx, run.Tenant, run.ID, relay.InspectOptions{})
					if err != nil {
						t.Fatal(err)
					}

					if view.OutboxPending == 0 && view.InboxRecords > 0 {
						break
					}

					time.Sleep(10 * time.Millisecond)
				}
			}

			if calls.Load() != 1 {
				t.Fatalf("final handler calls=%d", calls.Load())
			}
		})
	}
}

func TestSQLTransportResumesLocalEach(t *testing.T) {
	for _, tc := range databases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			const service = "batch"
			item := relay.NewOperation[int, int](service, "item").ReadOnly()
			notify := relay.NewOperation[[]int, relay.Unit](service, "notify")
			flow := relay.MustDefine("local", "v1", func(b *relay.Builder, in relay.Ref[[]int]) relay.Plan[[]int] {
				values := relay.Each(b, item, in)

				return relay.Plan[[]int]{
					Result:       values,
					AfterSuccess: []relay.Action{relay.CallTask(b, notify, values)},
				}
			})
			cfg := tc.worker(t, "local-"+rand.Text(), service)
			cfg.Definitions = []relay.Definition{flow}
			client, err := relay.NewClient(cfg)
			if err != nil {
				t.Fatal(err)
			}

			items := make([]int, 33)

			for i := range items {
				items[i] = i
			}

			run, err := registered(t, client, flow).ForTenant("t").WithKey("batch").WithInput(items).Submit(ctx)
			if err != nil {
				t.Fatal(err)
			}

			calls, notified := 0, false
			batch := relay.NewService(service)
			item.On(batch).Bind(func(c relay.Call, v int) (int, error) {
				calls++

				if v == 32 && c.Attempt() == 1 {
					return 0, relay.Retry("retry_last", time.Millisecond)
				}

				return v, nil
			})
			notify.On(batch).Bind(func(_ relay.Call, _ []int) (relay.Unit, error) {
				notified = true

				return relay.Unit{}, relay.Reject("unavailable")
			})
			worker, err := relay.NewNode(cfg).Service(batch).Build()
			if err != nil {
				t.Fatal(err)
			}

			for !notified {
				if err := worker.Tick(ctx); err != nil {
					t.Fatal(err)
				}
			}

			got, err := run.Wait(ctx)

			if err != nil || !slices.Equal(got, items) || calls != len(items)+1 {
				t.Fatalf("result=%v calls=%d err=%v", got, calls, err)
			}

			page, err := run.InspectPage(ctx, relay.InspectOptions{Offset: 32})

			if err != nil || page.Status.State != relay.Succeeded || page.Status.ItemsCompleted != len(items) ||
				page.OutboxPending != 0 || page.InboxRecords != 0 || len(page.Steps) != 3 {
				t.Fatalf("after notification: %+v err=%v", page, err)
			}
		})
	}
}
