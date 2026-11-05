package relay

import (
	"context"
	"testing"
	"time"
)

func startSignalTest(
	t *testing.T,
	attempts int,
	handler func(Call, string) (string, error),
) (*cluster, Run[string], string) {
	t.Helper()
	op := NewOperation[string, string]("worker", "wait").ReadOnly()
	w := MustDefine("signal-wait", "v1", func(b *Builder, in Ref[string]) Plan[string] {
		return Plan[string]{Result: CallTask(b, op, in)}
	})
	workerService := NewService("worker")
	op.On(workerService).Bind(handler)
	c := newCluster(t, []Definition{w}, workerService)
	c.nodes[0].cfg.MaxAttempts = attempts
	run, err := registered(t, c.nodes[0], w).ForTenant("tenant").
		WithKey("request").
		WithInput("in").
		Submit(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	return c, run, w.Definition().Result
}

func TestAwaitParksUntilMatchingSignalOrDeadline(t *testing.T) {
	ctx := context.Background()
	c, run, step := startSignalTest(t, 1, func(call Call, _ string) (string, error) {
		return Await[string](call, "approved", 24*time.Hour)
	})
	deadline := c.clock.Now().Add(24 * time.Hour)
	n := c.nodes[0]
	c.pump(t, 1)
	row, err := n.cfg.Store.Get(ctx, n.key(run.Tenant, run.ID))

	if err != nil || row.WakeAt != deadline.UnixMilli() {
		t.Fatalf("wake=%d, want deadline=%d, err=%v", row.WakeAt, deadline.UnixMilli(), err)
	}

	c.clock.Advance(23 * time.Hour)
	client, err := NewClient(n.cfg)
	if err != nil {
		t.Fatal(err)
	}

	if err := client.Signal(ctx, run.Tenant, run.ID, step, "approved", "\xff", "yes"); err == nil {
		t.Fatal("accepted a signal key that would change after a JSON round trip")
	}

	if err := client.Signal(ctx, run.Tenant, run.ID, step, "other", "event-1", "unrelated"); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 20)
	s, err := run.Snapshot(ctx)

	if err != nil || s.State != Reconciling || s.Steps[step].Attempt != 1 {
		t.Fatalf("unrelated callback woke waiting task: %+v, err=%v", s, err)
	}

	if err := client.Signal(ctx, run.Tenant, run.ID, step, "approved", "event-2", "yes"); err != nil {
		t.Fatal(err)
	}

	// Delivery occurred before the deadline even though the worker was offline.
	c.clock.Advance(2 * time.Hour)
	c.pump(t, 1)
	s, err = run.Snapshot(ctx)

	if err != nil || s.State != Succeeded || string(s.Result) != `"yes"` || s.Steps[step].Attempt != 2 {
		t.Fatalf("timely callback did not resume task: %+v, err=%v", s, err)
	}
}

func TestSignalBetweenAwaitAndHandlerReturn(t *testing.T) {
	ctx := context.Background()
	var n *Node
	c, run, _ := startSignalTest(t, 1, func(call Call, _ string) (string, error) {
		value, err := Await[string](call, "approved", time.Hour)

		if call.Attempt() == 1 {
			if sendErr := n.Signal(ctx, call.Tenant(), call.RunID(), call.StepID(), "approved", "event", "ok"); sendErr != nil {
				t.Error(sendErr)
			}
		}

		return value, err
	})
	n = c.nodes[0]

	// Keep the store clock fixed. A lost wake-up would leave this run parked.
	for range 2 {
		if err := n.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}

	s, err := run.Snapshot(ctx)

	if err != nil || s.State != Succeeded || string(s.Result) != `"ok"` {
		t.Fatalf("callback during handler completion lost: %+v, err=%v", s, err)
	}
}

func TestSignalExpiryRequiresResume(t *testing.T) {
	for _, delivery := range []string{"before_scan", "after_scan"} {
		t.Run(delivery, func(t *testing.T) {
			ctx := context.Background()
			c, run, step := startSignalTest(t, 1, func(call Call, _ string) (string, error) {
				return Await[string](call, "approved", time.Hour)
			})
			n := c.nodes[0]
			c.pump(t, 1)
			c.clock.Advance(time.Hour)

			if delivery == "after_scan" {
				c.pump(t, 1)
			}

			if err := n.Signal(ctx, run.Tenant, run.ID, step, "approved", "event", "late"); err != nil {
				t.Fatal(err)
			}

			c.pump(t, 2)
			s, err := run.Snapshot(ctx)

			if err != nil || s.State != RequiresAttention || s.Code != "signal_deadline_expired" {
				t.Fatalf("deadline not enforced: %+v, err=%v", s, err)
			}

			if err := n.Resume(ctx, run.Tenant, run.ID, step); err != nil {
				t.Fatal(err)
			}

			c.pump(t, 1)
			s, err = run.Snapshot(ctx)

			if err != nil || s.State != Succeeded || string(s.Result) != `"late"` {
				t.Fatalf("resume lost callback: %+v, err=%v", s, err)
			}
		})
	}
}

func TestAwaitUsesEarliestOutstandingDeadline(t *testing.T) {
	c, run, _ := startSignalTest(t, 1, func(call Call, _ string) (string, error) {
		_, _ = Await[string](call, "first", 24*time.Hour)
		_, _ = Await[string](call, "second", time.Hour)

		return "ignored", nil
	})
	c.pump(t, 1)
	c.clock.Advance(time.Hour)
	c.pump(t, 1)
	s, err := run.Snapshot(context.Background())

	if err != nil || s.State != RequiresAttention || s.Code != "signal_deadline_expired" {
		t.Fatalf("shorter deadline ignored: %+v, err=%v", s, err)
	}
}

func TestAwaitDoesNotResetPriorRetryBudget(t *testing.T) {
	ctx := context.Background()
	c, run, step := startSignalTest(t, 2, func(call Call, _ string) (string, error) {
		if call.Attempt() == 2 {
			return Await[string](call, "approved", time.Hour)
		}

		return "", Retry("temporary", time.Millisecond)
	})
	c.pump(t, 2)

	if err := c.nodes[0].Signal(ctx, run.Tenant, run.ID, step, "approved", "event", "ok"); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 5)
	s, err := run.Snapshot(ctx)

	if err != nil || s.Code != "retry_budget_exhausted" || s.Steps[step].Attempt != 3 {
		t.Fatalf("wrong retry budget across wait: %+v, err=%v", s, err)
	}
}
