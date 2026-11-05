package relay

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func TestInterruptedWorkerHandsOffLastAttempt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	started := make(chan struct{})
	var attempts atomic.Int32
	c, w := batchWorker(t, func(call Call, v int) (int, error) {
		if attempts.Add(1) == 1 {
			close(started)
			<-call.Context().Done()

			return 0, fmt.Errorf("interrupted: %w", call.Context().Err())
		}

		return v, nil
	})
	n := c.nodes[0]
	n.cfg.MaxAttempts = 1
	r, err := registered(t, n, w).ForTenant("t").WithKey("handoff").WithInput([]int{7}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	worker, stop := context.WithCancel(ctx)
	defer stop()

	done := make(chan error, 1)
	go func() { done <- n.Serve(worker) }()

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	stop()

	if err := <-done; err != nil {
		t.Fatal(err)
	}

	c.pump(t, 3)

	if s, err := r.Status(ctx); err != nil || s.State != Succeeded || attempts.Load() != 2 {
		t.Fatalf("handoff: %+v %v, attempts %d", s, err, attempts.Load())
	}
}

func TestShutdownDrainsClaimedHandlersOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	started := make(chan struct{}, 8)
	release := make(chan struct{})
	c, w := batchWorker(t, func(call Call, v int) (int, error) {
		started <- struct{}{}

		select {
		case <-release:
			return v, nil
		case <-call.Context().Done():
			return 0, call.Context().Err()
		}
	})
	n := c.nodes[0]
	n.cfg.Concurrency = 2
	n.cfg.DrainTimeout = time.Second
	r, err := registered(t, n, w).ForTenant("t").WithKey("drain").WithInput([]int{1, 2, 3, 4, 5, 6, 7, 8}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	worker, stop := context.WithCancel(ctx)
	defer stop()

	done := make(chan error, 1)
	go func() { done <- n.Serve(worker) }()

	for range 2 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	stop()
	close(release)

	if err := <-done; err != nil {
		t.Fatal(err)
	}

	if s, err := r.Status(ctx); err != nil || s.ItemsCompleted != 2 || len(started) != 0 {
		t.Fatalf("drain: %+v %v, extra handlers %d", s, err, len(started))
	}

	c.pump(t, 10)

	if s, err := r.Status(ctx); err != nil || s.State != Succeeded {
		t.Fatalf("handoff: %+v %v", s, err)
	}
}

func TestWorkerSkipsOtherPlansAcrossFullPage(t *testing.T) {
	ctx := context.Background()
	op := NewOperation[int, int]("svc", "work").ReadOnly()
	flow := func(v string) Workflow[int, int] {
		return MustDefine(
			"job",
			v,
			func(b *Builder, in Ref[int]) Plan[int] { return Plan[int]{Result: CallTask(b, op, in)} },
		)
	}
	first, second := flow("v1"), flow("v2")
	service := NewService("svc")
	op.On(service).Bind(func(_ Call, in int) (int, error) { return in, nil })
	c := newCluster(t, []Definition{first}, service)
	old := c.nodes[0]
	old.cfg.Concurrency = 1
	cfg := old.cfg
	cfg.Definitions = []Definition{second}
	newer, err := NewNode(cfg).Service(service).Build()
	if err != nil {
		t.Fatal(err)
	}

	var runs []Run[int]
	jobs := registered(t, newer, second).ForTenant("t")

	for i := range 9 {
		r, err := jobs.WithKey(fmt.Sprint(i)).WithInput(i).Submit(ctx)
		if err != nil {
			t.Fatal(err)
		}

		runs = append(runs, r)
	}

	key := newer.key("t", runs[0].ID)
	before, err := cfg.Store.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}

	c.clock.Advance(time.Second)
	local, err := registered(t, old, first).ForTenant("t").WithKey("local").WithInput(42).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 4)

	if s, err := local.Status(ctx); err != nil || s.State != Succeeded {
		t.Fatalf("starved: %+v %v", s, err)
	}

	after, err := cfg.Store.Get(ctx, key)

	if err != nil || after.Revision != before.Revision {
		t.Fatalf("unsupported work was changed: %d -> %d %v", before.Revision, after.Revision, err)
	}

	for _, r := range runs {
		if s, err := r.Status(ctx); err != nil || s.State.Terminal() || s.State == RequiresAttention {
			t.Fatalf("unsupported plan: %+v %v", s, err)
		}
	}

	for range 6 {
		if err := newer.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}

	for _, r := range runs {
		if s, err := r.Status(ctx); err != nil || s.State != Succeeded {
			t.Fatalf("replacement: %+v %v", s, err)
		}
	}
}

func TestPlanAttemptTimeoutOverridesWorker(t *testing.T) {
	op := NewOperation[int, int]("svc", "work").WithAttemptTimeout(15 * time.Millisecond)
	w := MustDefine(
		"deadline",
		"v1",
		func(b *Builder, i Ref[int]) Plan[int] { return Plan[int]{Result: CallTask(b, op, i)} },
	)
	plain := NewOperation[int, int]("svc", "work")
	svcService := NewService("svc")
	plain.On(svcService).Bind(func(call Call, i int) (int, error) {
		deadline, ok := call.Context().Deadline()

		if !ok || time.Until(deadline) > 100*time.Millisecond {
			t.Fatal("plan timeout missing")
		}

		<-call.Context().Done()

		return 0, call.Context().Err()
	})
	c := newCluster(t, []Definition{w}, svcService)
	ctx := context.Background()
	r, err := registered(t, c.nodes[0], w).ForTenant("t").WithKey("k").WithInput(1).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 1)
	s, err := r.Status(ctx)

	if err != nil || s.State != RequiresAttention || s.Code != "unclassified_error" {
		t.Fatalf("handler deadline mistaken for shutdown: %+v %v", s, err)
	}
}

func TestWorkerStopsAroundExternalResponse(t *testing.T) {
	for _, confirmed := range []bool{false, true} {
		t.Run(fmt.Sprintf("confirmed-%t", confirmed), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var executes, resolves int
			var intent Invocation
			provider := AdapterFuncs[string, string]{
				ExecuteFunc: func(ctx context.Context, k Invocation, in string) (string, error) {
					executes++
					intent = k
					cancel()

					if confirmed {
						return "receipt", nil
					}

					return "", ctx.Err()
				},
				ResolveFunc: func(_ context.Context, k Invocation, in string) (string, error) {
					resolves++

					if k.Key != intent.Key || k.FencingToken <= intent.FencingToken {
						t.Errorf("bad takeover: original=%+v new=%+v", intent, k)
					}

					return "receipt", nil
				},
			}
			c, r, _ := startSignalTest(t, 2, func(call Call, in string) (string, error) {
				v, err := Effect(call, "issue", provider, in)

				if err == nil && call.Context().Err() != nil {
					return "", call.Context().Err()
				}

				return v, err
			})

			if err := c.nodes[0].Tick(ctx); err != nil {
				t.Fatal(err)
			}

			c.clock.Advance(time.Second)
			c.pump(t, 2)
			s, err := r.Snapshot(context.Background())

			if err != nil || s.State != Succeeded || string(s.Result) != "\"receipt\"" || executes != 1 ||
				confirmed && resolves != 0 ||
				!confirmed && resolves != 1 {
				t.Fatalf("snapshot=%+v execute=%d resolve=%d err=%v", s, executes, resolves, err)
			}
		})
	}
}
