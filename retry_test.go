package relay

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRetryPolicyFollowsAcceptedPlan(t *testing.T) {
	ctx := context.Background()
	plain := NewOperation[int, int]("worker", "deliver")
	custom := NewOperation[int, int]("worker", "deliver").WithRetry(RetryPolicy{
		MaxAttempts: 3, MinDelay: time.Second, MaxDelay: time.Hour,
	})
	define := func(version string, op Operation[int, int]) Workflow[int, int] {
		return MustDefine("delivery", version, func(b *Builder, in Ref[int]) Plan[int] {
			return Plan[int]{Result: CallTask(b, op, in)}
		})
	}
	old := define("v1", plain)
	current := define("v2", custom)

	if old.Definition().Hash == define("v1", custom).Definition().Hash {
		t.Fatal("retry policy missing from manifest hash")
	}

	empty := NewOperation[int, int]("worker", "deliver").WithRetry(RetryPolicy{})

	if old.Definition().Hash != define("v1", empty).Definition().Hash {
		t.Fatal("empty override changed the manifest")
	}

	deliver := func(c Call, in int) (int, error) {
		switch c.Attempt() {
		case 1:
			return 0, Retry("delivery", 1024*time.Second)
		case 2:
			return 0, Retry("delivery", time.Millisecond)
		default:
			return 0, Retry("delivery", 24*time.Hour)
		}
	}
	workerService := NewService("worker")
	custom.On(workerService).Bind(deliver)
	c := newCluster(t, []Definition{old, current}, workerService)
	n := c.nodes[0]
	n.cfg.MaxAttempts = 1
	start := c.clock.Now()
	first, err := registered(t, n, old).ForTenant("tenant").WithKey("old").WithInput(1).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	run, err := registered(t, n, current).ForTenant("tenant").WithKey("new").WithInput(1).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	check := func(r Run[int], attempt int, at time.Time) {
		t.Helper()
		m, err := n.Inspect(ctx, r.Tenant, r.ID)
		if err != nil {
			t.Fatal(err)
		}

		s := m.Steps[old.Definition().Result]

		if s.NextAt != at.UnixMilli() || s.Attempt != attempt {
			t.Fatalf("want attempt %d and wake at %v, got %+v", attempt, at, s)
		}
	}
	c.pump(t, 1)
	check(first, 1, start.Add(n.cfg.RetryMax))
	wake := start.Add(1024 * time.Second)
	check(run, 1, wake)

	// Another replica can serve both versions with the original binding.
	replica := NewService("worker")
	plain.On(replica).Bind(deliver)
	replacement, err := NewNode(n.cfg).Service(replica).Build()
	if err != nil {
		t.Fatal(err)
	}

	c.nodes[0] = replacement
	c.clock.Advance(wake.Sub(c.clock.Now()))
	c.pump(t, 1)
	check(run, 2, wake.Add(time.Second))
	s, err := first.Snapshot(ctx)

	if err != nil || s.Code != "retry_budget_exhausted" {
		t.Fatal(s, err)
	}

	c.clock.Advance(wake.Add(time.Second).Sub(c.clock.Now()))
	c.pump(t, 1)
	check(run, 3, wake.Add(time.Second+time.Hour))
	c.clock.Advance(time.Hour)
	c.pump(t, 1)
	s, err = run.Snapshot(ctx)

	if err != nil || s.Code != "retry_budget_exhausted" || s.Steps[current.Definition().Result].Attempt != 3 {
		t.Fatal(s, err)
	}
}

func TestRetryPolicyValidation(t *testing.T) {
	for _, p := range []RetryPolicy{
		{MaxAttempts: -1}, {MinDelay: -1}, {MaxDelay: -1}, {MinDelay: time.Hour, MaxDelay: time.Second},
	} {
		op := NewOperation[int, int]("worker", "send").WithRetry(p)
		_, err := Define("delivery", "v1", func(b *Builder, in Ref[int]) Plan[int] {
			return Plan[int]{Result: CallTask(b, op, in)}
		})

		if !errors.Is(err, ErrInvalidPlan) {
			t.Fatalf("accepted %+v: %v", p, err)
		}
	}

	c := newCluster(t, nil, NewService("worker"))
	op := NewOperation[int, int]("worker", "send").WithRetry(RetryPolicy{MinDelay: time.Minute})
	flow := MustDefine("delivery", "v1", func(b *Builder, in Ref[int]) Plan[int] {
		return Plan[int]{Result: CallTask(b, op, in)}
	})
	cfg := c.nodes[0].cfg
	cfg.Definitions = []Definition{flow}

	workerService := NewService("worker")
	op.On(workerService).Bind(func(Call, int) (int, error) { return 0, nil })

	if _, err := NewNode(cfg).Service(workerService).Build(); err == nil {
		t.Fatal("accepted minimum above inherited maximum")
	}
}

func TestProviderWaitKeepsFailureBudget(t *testing.T) {
	ctx := context.Background()
	var key string
	var resolves int
	adapter := AdapterFuncs[string, string]{
		ExecuteFunc: func(_ context.Context, inv Invocation, _ string) (string, error) {
			if key != "" {
				t.Error("repeated Execute")
			}

			key = inv.Key

			return "", Unknown("lost_response", time.Millisecond)
		},
		ResolveFunc: func(_ context.Context, inv Invocation, _ string) (string, error) {
			if inv.Key != key || inv.Attempt != 1 {
				t.Errorf("changed invocation: %+v", inv)
			}

			resolves++

			if resolves <= 3 {
				return "", Awaiting("processing", 20*time.Second)
			}

			return "", Unknown("lost_response", time.Millisecond)
		},
	}
	c, run, step := startSignalTest(t, 2, func(call Call, in string) (string, error) {
		return Effect(call, "check", adapter, in)
	})
	n := c.nodes[0]
	c.pump(t, 1)

	for i := 0; i < 3; i++ {
		start := c.clock.Now()
		c.pump(t, 1)
		row, err := n.cfg.Store.Get(ctx, n.key(run.Tenant, run.ID))

		if err != nil || row.WakeAt != start.Add(20*time.Second).UnixMilli() {
			t.Fatalf("poll %d wake %d, %v", i, row.WakeAt, err)
		}

		c.clock.Advance(time.UnixMilli(row.WakeAt).Sub(c.clock.Now()))
	}

	c.pump(t, 2)
	s, err := run.Snapshot(ctx)

	if err != nil || s.Code != "retry_budget_exhausted" || s.Steps[step].Attempt != 5 || resolves != 4 {
		t.Fatalf("resolves %d, snapshot %+v, err %v", resolves, s, err)
	}
}

func TestUntrackedAwaitingCannotBypassBudget(t *testing.T) {
	c, run, _ := startSignalTest(t, 1, func(call Call, in string) (string, error) {
		return "", Awaiting("processing", time.Hour)
	})
	c.pump(t, 1)
	s, err := run.Snapshot(context.Background())

	if err != nil || s.Code != "untracked_external_outcome" {
		t.Fatal(s, err)
	}
}

func TestPendingBackoffDoesNotInflateFirstFailureDelay(t *testing.T) {
	c, run, step := startSignalTest(t, 1, func(call Call, in string) (string, error) {
		check := func(context.Context, Invocation, string) (string, error) {
			if call.Attempt() == 5 {
				return "", Unknown("unavailable", 0)
			}

			return "", Awaiting("processing", 0)
		}

		return Effect(call, "lookup", AdapterFuncs[string, string]{ExecuteFunc: check, ResolveFunc: check}, in)
	})
	n := c.nodes[0]
	n.cfg.RetryMin = time.Second
	n.cfg.RetryMax = time.Minute
	ctx := context.Background()

	for i := 1; i <= 5; i++ {
		start := c.clock.Now()

		if err := n.Tick(ctx); err != nil {
			t.Fatal(err)
		}

		record, err := n.cfg.Store.Get(ctx, n.key(run.Tenant, run.ID))
		if err != nil {
			t.Fatal(err)
		}

		delay := time.UnixMilli(record.WakeAt).Sub(start)
		limit := time.Second << (i - 1)

		if i == 5 {
			limit = time.Second
		}

		if delay < limit/2 || delay > limit {
			t.Fatalf("%s attempt %d delay %s outside [%s, %s]", step, i, delay, limit/2, limit)
		}

		c.clock.Advance(delay)
	}
}
