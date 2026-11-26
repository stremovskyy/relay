package relay

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stremovskyy/relay/store"
)

func splitFlow(t *testing.T, count int, f func(Call, int) (int, error)) (*cluster, Run[[]int], string) {
	t.Helper()
	worker := NewService("worker")
	op := NewOperation[int, int](worker, "value").ReadOnly().Bind(f)
	c := newCluster(t, nil, NewService("caller"), worker)
	c.nodes[1].cfg.Concurrency = 1
	flow := Pipe[[]int, []int]("parts").Each(op).MustBuild()
	run, err := registered(
		t,
		c.nodes[0],
		flow,
	).ForTenant("t").
		WithInput(numberedItems(count)).
		Submit(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	return c, run, flow.Definition().Result
}

func TestProviderPartitions(t *testing.T) {
	ctx := context.Background()

	for _, count := range []int{8, 9, 16, 17, 24, 31, 32, 33, 40, 41, 66, 95} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			calls := make([]int, count)
			var wantID string
			c, r, root := splitFlow(t, count, func(call Call, i int) (int, error) {
				if call.RunID() != wantID || call.Attempt() != 1 {
					t.Errorf("identity %s attempt %d", call.RunID(), call.Attempt())
				}

				calls[i]++

				return i, nil
			})
			wantID = r.ID
			w := c.nodes[1]
			c.pump(t, 1)
			parts := (min(count, eachWindow) + partWidth(count) - 1) / partWidth(count)
			keys, err := w.cfg.Store.Due(ctx, w.cfg.Namespace, w.Service(), eachWindow)

			if err != nil || len(keys) != parts {
				t.Fatalf("due=%d want %d: %v", len(keys), parts, err)
			}

			w.cfg.Concurrency = 16 // Resume with different worker capacity.

			for pass := 0; pass < count+20; pass++ {
				c.bus.Reverse()
				c.pump(t, 1)
			}

			snap, err := r.Snapshot(ctx)

			if err != nil || snap.State != Succeeded {
				t.Fatalf("result %s: %v %v", snap.State, snap.Code, err)
			}

			got, err := r.Wait(ctx)

			if err != nil || !slices.Equal(got, numberedItems(count)) {
				t.Fatalf("result %v: %v", got, err)
			}

			for i, n := range calls {
				if n != 1 {
					t.Fatalf("item %d ran %d times", i, n)
				}
			}

			status, err := w.Status(ctx, r.Tenant, r.ID)

			if err != nil || status.ItemsCompleted != count || status.ItemsTotal != count {
				t.Fatalf("status %+v: %v", status, err)
			}

			page, err := w.InspectPage(ctx, r.Tenant, r.ID, InspectOptions{Offset: 5, Limit: 16})

			if err != nil || page.Total != count+1 || page.OutboxPending != 0 || len(page.Steps) != min(16, count-4) {
				t.Fatalf("page %+v: %v", page, err)
			}

			for i, step := range page.Steps {
				if step.ID != itemID(root, i+4) || step.State != string(success) {
					t.Fatalf("item %d %+v", i, step)
				}
			}

			view, err := w.Inspect(ctx, r.Tenant, r.ID)

			if err != nil || len(view.Steps) != count+1 || view.Steps[itemID(root, count-1)].Attempt != 1 {
				t.Fatal(len(view.Steps), err)
			}

			q := RunQuery{Limit: 1}
			listed := 0

			for {
				p, err := w.ListRuns(ctx, q)
				if err != nil {
					t.Fatal(err)
				}

				for _, entry := range p.Runs {
					listed++

					if entry.ID != r.ID || entry.ItemsCompleted != count {
						t.Fatal(entry)
					}
				}

				if p.Next.ID == "" {
					break
				}

				q.After = p.Next
			}

			if listed != 1 {
				t.Fatal(listed)
			}
		})
	}
}

func TestPartitionSignalsResumeAndReplay(t *testing.T) {
	ctx := context.Background()
	c, r, root := splitFlow(t, 67, func(call Call, i int) (int, error) {
		if i == 23 && call.Attempt() == 1 {
			return 0, Attention("paused")
		}

		if i == 42 {
			return Await[int](call, "result", time.Minute)
		}

		return i, nil
	})
	w := c.nodes[1]
	c.pump(t, 21)
	item := itemID(root, 42)
	signal := func() error { return w.Signal(ctx, r.Tenant, r.ID, item, "result", "key", 42) }

	if err := signal(); err != nil {
		t.Fatal(err)
	}

	if err := w.Resume(ctx, r.Tenant, r.ID, itemID(root, 23)); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 80)
	snap, err := r.Snapshot(ctx)

	if err != nil || snap.State != Succeeded || snap.Steps[itemID(root, 23)].Attempt != 2 {
		t.Fatal(snap.State, err)
	}

	if err := signal(); err != nil {
		t.Fatal(err)
	}

	if err := w.Signal(ctx, r.Tenant, r.ID, item, "result", "key", -1); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
}

type interruptPart struct {
	store.Store

	blocked string
}

func (s interruptPart) Update(ctx context.Context, k store.Key, fn func(store.Transaction) error) error {
	if k.Run == s.blocked {
		return store.ErrConflict
	}

	return s.Store.Update(ctx, k, fn)
}

func TestPartialAdmissionRedelivery(t *testing.T) {
	ctx := context.Background()
	calls := make([]int, eachWindow)

	c, r, _ := splitFlow(t, eachWindow, func(_ Call, i int) (int, error) { calls[i]++; return i, nil })
	w := c.nodes[1]

	if err := c.nodes[0].Tick(ctx); err != nil {
		t.Fatal(err)
	}

	var delivery []byte

	_, err := c.bus.Drain(ctx, "worker", func(ctx context.Context, b []byte) error { delivery = b; return nil }, 1)

	if err != nil || len(delivery) == 0 {
		t.Fatal(err)
	}

	db := w.cfg.Store
	w.cfg.Store = interruptPart{db, partID(r.ID, 2)}

	if err = w.Receive(ctx, delivery); !errors.Is(err, store.ErrConflict) || c.bus.Pending() != 0 {
		t.Fatal("partial command acknowledged", err)
	}

	w.cfg.Store = db
	w.cfg.Concurrency = 16

	for i := 0; i < 12; i++ {
		if err := w.Tick(ctx); err != nil {
			t.Fatal(err)
		}

		c.clock.Advance(time.Millisecond)
	}

	if err = w.Receive(ctx, delivery); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 40)
	snap, err := r.Snapshot(ctx)

	if err != nil || snap.State != Succeeded {
		t.Fatal(snap.State, err)
	}

	for i, count := range calls {
		if count != 1 {
			t.Fatal(i, count)
		}
	}
}

func TestStopBeforePartitionAdmission(t *testing.T) {
	for _, early := range []bool{false, true} {
		ctx := context.Background()
		c, r, _ := splitFlow(
			t,
			32,

			func(_ Call, i int) (int, error) { t.Fatal("started after stop", i); return i, nil },
		)

		if err := c.nodes[0].Tick(ctx); err != nil {
			t.Fatal(err)
		}

		if err := r.Cancel(ctx); err != nil {
			t.Fatal(err)
		}

		if err := c.nodes[0].Tick(ctx); err != nil {
			t.Fatal(err)
		}

		if early {
			c.bus.Reverse()
		}

		c.pump(t, 15)
		snap, err := r.Snapshot(ctx)

		if err != nil || snap.State != Cancelled {
			t.Fatal(snap.State, snap.Code, err)
		}
	}
}

func TestPartitionedResultLimit(t *testing.T) {
	ctx := context.Background()
	svc := NewService("worker")
	op := NewOperation[int, string](
		svc,
		"text",
	).ReadOnly().
		BindFunc(func(int) string { return strings.Repeat("x", 1152) })
	flow := Pipe[[]int, []string]("limit").Each(op).MustBuild()
	c := newCluster(t, nil, NewService("caller"), svc)
	c.nodes[1].cfg.Concurrency = 1
	n := c.nodes[0]
	n.cfg.MaxMessageBytes = 16 << 10
	r, err := registered(t, n, flow).ForTenant("t").WithInput(numberedItems(16)).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 26)
	snap, err := r.Snapshot(ctx)

	if err != nil || snap.State != RequiresAttention || snap.Code != "fanout_result_limit" {
		t.Fatal(snap.State, snap.Code, err)
	}

	n.cfg.MaxMessageBytes = 32 << 10

	if err = n.Resume(ctx, r.Tenant, r.ID, flow.Definition().Result); err != nil {
		t.Fatal(err)
	}

	snap, err = r.Snapshot(ctx)

	if err != nil || snap.State != Succeeded {
		t.Fatal(snap.State, err)
	}
}
