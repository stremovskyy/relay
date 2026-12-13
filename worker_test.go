package relay

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stremovskyy/relay/store"
)

type checkedTransport struct {
	Transport

	checkErr error
	exit     chan error
}

func (tr checkedTransport) Check(context.Context) error { return tr.checkErr }

func (tr checkedTransport) Consume(ctx context.Context, _ string, _ func(context.Context, []byte) error) error {
	select {
	case err := <-tr.exit:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

type failedScan struct {
	store.Store

	err error
}

func (s failedScan) Due(context.Context, string, string, int) ([]store.Key, error) {
	return nil, s.err
}

func TestStartChecksWorkerBeforeReturning(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c, _ := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]

	if err := n.Stop(); err != nil {
		t.Fatal(err)
	}

	expired, stop := context.WithCancel(ctx)
	stop()

	if err := n.Start(expired); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled start: %v", err)
	}

	broken := errors.New("unavailable")
	n.cfg.Transport = checkedTransport{Transport: c.bus, checkErr: broken}

	if err := n.Start(ctx); !errors.Is(err, broken) {
		t.Fatalf("transport check: %v", err)
	}

	n.cfg.Transport = c.bus
	journal := n.cfg.Store
	n.cfg.Store = failedScan{journal, broken}

	if err := n.Start(ctx); !errors.Is(err, broken) {
		t.Fatalf("first scan: %v", err)
	}

	n.cfg.Store = journal

	if err := n.Start(ctx); err != nil {
		t.Fatal(err)
	}

	defer n.Stop()

	if n.Start(ctx) == nil || n.Serve(ctx) == nil {
		t.Fatal("allowed two workers on one node")
	}
}

func TestStopIsConcurrentAndRestartable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c, _ := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]

	const callers = 8
	results := make(chan error, callers)

	for range 2 {
		for range callers {
			go func() { results <- n.Start(ctx) }()
		}

		started := 0

		for range callers {
			if err := <-results; err == nil {
				started++
			}
		}

		if started != 1 {
			t.Fatalf("started %d workers", started)
		}

		for range callers {
			go func() { results <- n.Stop() }()
		}

		for range callers {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestWorkerFailureInterruptsWaitAndAllowsRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	started := make(chan struct{})
	var attempts atomic.Int32
	c, flow := batchWorker(t, func(call Call, v int) (int, error) {
		if attempts.Add(1) == 1 {
			close(started)
			<-call.Context().Done()

			return 0, call.Context().Err()
		}

		return v, nil
	})
	n := c.nodes[0]
	exit := make(chan error, 1)
	n.cfg.Transport = checkedTransport{Transport: c.bus, exit: exit}
	client := registered(t, n, flow).ForTenant("demo")

	if err := n.Start(ctx); err != nil {
		t.Fatal(err)
	}

	run, err := client.WithInput([]int{7}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	broken := errors.New("consumer disconnected")
	exit <- broken

	if _, err := run.Wait(ctx); !errors.Is(err, broken) {
		t.Fatalf("worker failure lost in Wait: %v", err)
	}

	for range 2 {
		if err := n.Stop(); !errors.Is(err, broken) {
			t.Fatalf("worker failure lost in Stop: %v", err)
		}
	}

	c.clock.Advance(time.Second)

	if err := n.Start(ctx); err != nil {
		t.Fatal(err)
	}

	defer n.Stop()

	if got, err := run.Wait(ctx); err != nil || len(got) != 1 || got[0] != 7 {
		t.Fatalf("recovery: %v, %v", got, err)
	}
}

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

func TestDefaultLeaseReclaimsCrashedAttemptAndFencesLateResult(t *testing.T) {
	ctx := context.Background()
	c, run, _ := startSignalTest(t, 2, func(call Call, _ string) (string, error) {
		if call.Attempt() == 1 {
			return "old", nil
		}

		return "new", nil
	})
	n := c.nodes[0]
	n.cfg.Lease = 0

	if err := n.cfg.prepare(false); err != nil {
		t.Fatal(err)
	}

	key := n.key(run.Tenant, run.ID)
	first := claimWindow(t, n, key, 1)[0]
	late := n.execute(ctx, key, first)
	c.clock.Advance(3*time.Second - time.Millisecond)

	if keys, err := n.scan(ctx); err != nil || len(keys) != 0 {
		t.Fatalf("early takeover %v: %v", keys, err)
	}

	c.clock.Advance(time.Millisecond)
	next := claimWindow(t, n, key, 1)

	if len(next) != 1 || next[0].task.Token <= first.task.Token {
		t.Fatal("replacement did not acquire a new token at expiry")
	}

	if _, err := n.complete(ctx, key, []*taskResult{late}, false); err != nil || !errors.Is(late.err, ErrFenced) {
		t.Fatalf("stale write: %v, %v", late.err, err)
	}

	result := n.execute(ctx, key, next[0])

	if _, err := n.complete(ctx, key, []*taskResult{result}, false); err != nil {
		t.Fatal(err)
	}

	snap, err := run.Snapshot(ctx)

	if err != nil || snap.State != Succeeded || string(snap.Result) != "\"new\"" {
		t.Fatalf("replacement result: %+v %v", snap, err)
	}
}
