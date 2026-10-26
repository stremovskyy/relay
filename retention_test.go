package relay

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stremovskyy/relay/store"
)

func TestPruneKeepsIdentityAndDropsPages(t *testing.T) {
	ctx := context.Background()
	c, w := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]
	input := numberedItems(eachWindow + 1)
	k := "items"
	r, err := w.On(n).ForTenant("tenant").Submit(ctx, k, input)
	if err != nil {
		t.Fatal(err)
	}

	key := n.key(r.Tenant, r.ID)
	c.clock.Advance(time.Hour)

	if err := n.Prune(ctx, r.Tenant, r.ID, c.clock.Now()); !errors.Is(err, ErrNotPrunable) {
		t.Fatal(err)
	}

	c.pump(t, len(input)+1)
	before, err := n.cfg.Store.Get(ctx, key)

	if err != nil || before.PageCount == 0 {
		t.Fatalf("missing pages: %d %v", before.PageCount, err)
	}

	c.clock.Advance(time.Hour)

	if err := n.Prune(ctx, r.Tenant, r.ID, c.clock.Now()); err != nil {
		t.Fatal(err)
	}

	after, err := n.cfg.Store.Get(ctx, key)

	if err != nil || after.PageCount != 0 || after.WakeAt != store.Idle || len(after.Data) >= len(before.Data) {
		t.Fatal("payload survived", err)
	}

	if _, err := n.cfg.Store.ReadPage(ctx, key, 1); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}

	if status, err := r.Status(ctx); err != nil || !status.Pruned || status.State != Succeeded ||
		status.ItemsCompleted != len(input) {
		t.Fatalf("lost status: %+v %v", status, err)
	}

	if _, err := r.Snapshot(ctx); !errors.Is(err, ErrPruned) {
		t.Fatal(err)
	}

	for _, v := range [][]int{input, {999}} {
		if _, err := w.On(n).ForTenant("tenant").Submit(ctx, k, v); !errors.Is(err, ErrPruned) {
			t.Fatal("duplicate accepted", err)
		}
	}
}

func TestPruneWaitsForAfterSuccess(t *testing.T) {
	ctx := context.Background()
	main := NewOperation[int, int](NewService("svc"), "primary")
	after := NewOperation[int, int](NewService("svc"), "notify")
	flow := MustDefine("notify", "v1", func(b *Builder, i Ref[int]) Plan[int] {
		result := CallTask(b, main, i)

		return Plan[int]{Result: result, AfterSuccess: []Action{CallTask(b, after, result)}}
	})
	c := newCluster(
		t,
		[]Definition{flow},
		NewService(
			"svc",
			Bind(main, func(_ Call, i int) (int, error) { return i, nil }),
			Bind(after, func(_ Call, i int) (int, error) { return 0, Attention("needs_review") }),
		),
	)
	n := c.nodes[0]
	r, err := flow.On(n).ForTenant("t").Submit(ctx, "k", 1)
	if err != nil {
		t.Fatal(err)
	}

	for range 2 {
		c.pump(t, 1)

		if s, err := r.Status(ctx); err != nil || s.State != Succeeded {
			t.Fatal(s, err)
		}

		if err := n.Prune(ctx, r.Tenant, r.ID, c.clock.Now()); !errors.Is(err, ErrNotPrunable) {
			t.Fatal(err)
		}
	}
}

func TestListRunsBoundedFilteredPages(t *testing.T) {
	ctx := context.Background()
	c, w := batchWorker(t, func(_ Call, i int) (int, error) {
		if i == 1 {
			return 0, Attention("hold")
		}

		return i, nil
	})
	n := c.nodes[0]

	for i, tenant := range []string{"a", "b", "c"} {
		if _, err := w.On(n).ForTenant(tenant).Submit(ctx, "k", []int{i}); err != nil {
			t.Fatal(err)
		}
	}

	c.pump(t, 2)
	q := RunQuery{State: RequiresAttention, Limit: 1, UpdatedBefore: c.clock.Now()}
	var runs []RunSummary

	for i := 0; ; i++ {
		page, err := n.ListRuns(ctx, q)

		if err != nil || i > 3 {
			t.Fatal(page, err)
		}

		runs = append(runs, page.Runs...)

		if page.Next.ID == "" {
			break
		}

		q.After = page.Next
	}

	if len(runs) != 1 || runs[0].Tenant != "b" {
		t.Fatal(runs)
	}

	if p, err := n.ListRuns(ctx, RunQuery{Tenant: "c", State: Succeeded}); err != nil || len(p.Runs) != 1 ||
		p.Runs[0].Tenant != "c" {
		t.Fatal(p, err)
	}

	if p, err := n.ListRuns(ctx, RunQuery{UpdatedBefore: c.clock.Now().Add(-time.Hour)}); err != nil ||
		len(p.Runs) > 0 {
		t.Fatal(p, err)
	}
}
