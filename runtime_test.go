package relay

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stremovskyy/relay/store"
	memoryStore "github.com/stremovskyy/relay/store/memory"
	memoryTransport "github.com/stremovskyy/relay/transport/memory"
)

type testRequest struct {
	Amount int `json:"amount"`
}
type testCharged struct {
	Payment string `json:"payment"`
	Amount  int    `json:"amount"`
}
type testCompleted struct {
	Payment string `json:"payment"`
	Receipt string `json:"receipt"`
}

var (
	testCharge  = NewOperation[testRequest, testCharged]("banker", "charge")
	testReceipt = NewOperation[testCharged, testCompleted]("receipts", "register")
	testNotify  = NewOperation[testCompleted, Unit]("notifier", "send")
)

func paymentWorkflow() Workflow[testRequest, testCompleted] {
	return MustDefine("payment", "v1", func(b *Builder, in Ref[testRequest]) Plan[testCompleted] {
		charged := CallTask(b, testCharge, in)
		done := CallTask(b, testReceipt, charged)

		return Plan[testCompleted]{Result: done, AfterSuccess: []Action{CallTask(b, testNotify, done)}}
	})
}

type fakeClock struct{ ms atomic.Int64 }

func newClock() *fakeClock                   { c := &fakeClock{}; c.ms.Store(time.Now().UnixMilli()); return c }
func (c *fakeClock) Now() time.Time          { return time.UnixMilli(c.ms.Load()) }
func (c *fakeClock) Advance(d time.Duration) { c.ms.Add(d.Milliseconds()) }

type cluster struct {
	clock *fakeClock
	bus   *memoryTransport.Transport
	nodes []*Node
}

func newCluster(t *testing.T, defs []Definition, services ...*Service) *cluster {
	t.Helper()
	c := &cluster{clock: newClock(), bus: memoryTransport.New()}

	for _, svc := range services {
		n, err := NewNode(Config{
			Namespace:         "test",
			Service:           svc.Name,
			Store:             memoryStore.WithClock(c.clock.Now),
			Transport:         c.bus,
			Definitions:       defs,
			UnsafeDevelopment: true,
			Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
			Lease:             time.Second,
			AttemptTimeout:    time.Second,
			RetryMin:          time.Millisecond,
			RetryMax:          10 * time.Millisecond,
			MaxAttempts:       10,
		}).Service(svc).Build()
		if err != nil {
			t.Fatal(err)
		}

		c.nodes = append(c.nodes, n)
	}

	return c
}

func (c *cluster) pump(t *testing.T, rounds int) {
	t.Helper()

	for i := 0; i < rounds; i++ {
		for _, n := range c.nodes {
			if err := n.Tick(context.Background()); err != nil {
				t.Fatal(err)
			}
		}

		for _, n := range c.nodes {
			if _, err := c.bus.Drain(context.Background(), n.Service(), n.Receive, 1000); err != nil {
				t.Fatal(err)
			}
		}

		c.clock.Advance(5 * time.Millisecond)
	}
}

func registered[I, O any](t testing.TB, node *Node, flow Workflow[I, O]) WorkflowClient[I, O] {
	t.Helper()
	client, err := Register(node, flow)
	if err != nil {
		t.Fatal(err)
	}

	return client
}

func startTest(t *testing.T, c *cluster, w Workflow[testRequest, testCompleted]) Run[testCompleted] {
	t.Helper()
	run, err := registered(t, c.nodes[0], w).ForTenant("tenant-a").
		WithKey("request-a").
		WithInput(testRequest{250}).
		Submit(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	return run
}

func snapshotTest(t *testing.T, run Run[testCompleted]) Snapshot {
	t.Helper()
	s, err := run.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	return s
}

func basicServices(notifications *atomic.Int32) []*Service {
	bankerService := NewService("banker")
	testCharge.On(bankerService).
		Bind(func(c Call, in testRequest) (testCharged, error) { return testCharged{"pay", in.Amount}, nil })
	receiptsService := NewService("receipts")
	testReceipt.On(receiptsService).
		Bind(func(c Call, in testCharged) (testCompleted, error) { return testCompleted{in.Payment, "receipt"}, nil })
	notifierService := NewService("notifier")
	testNotify.On(notifierService).
		Bind(func(c Call, in testCompleted) (Unit, error) { notifications.Add(1); return Unit{}, nil })

	return []*Service{
		bankerService,
		receiptsService,
		notifierService,
	}
}

func TestPaymentCompletesAndNotifies(t *testing.T) {
	w := paymentWorkflow()
	var count atomic.Int32
	c := newCluster(t, []Definition{w}, basicServices(&count)...)
	run := startTest(t, c, w)
	c.pump(t, 40)
	s := snapshotTest(t, run)

	if s.State != Succeeded {
		t.Fatalf("state=%s code=%s steps=%v", s.State, s.Code, s.Steps)
	}

	if count.Load() != 1 {
		t.Fatalf("notifications=%d", count.Load())
	}

	result, err := run.Wait(context.Background())

	if err != nil || result.Receipt != "receipt" {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}

func TestSubmitConflictAndTenantIsolation(t *testing.T) {
	w := paymentWorkflow()
	var count atomic.Int32
	c := newCluster(t, []Definition{w}, basicServices(&count)...)
	ctx := context.Background()
	client := registered(t, c.nodes[0], w)
	first := client.ForTenant("tenant-a")
	second := client.ForTenant("tenant-b")

	a := startTest(t, c, w)
	b, err := first.WithKey("request-a").WithInput(testRequest{250}).Submit(ctx)

	if err != nil || a.ID != b.ID {
		t.Fatal("idempotent submission failed", err)
	}

	_, err = first.WithKey("request-a").WithInput(testRequest{251}).Submit(ctx)

	if !errors.Is(err, ErrConflict) {
		t.Fatalf("expected conflict: %v", err)
	}

	b, err = second.WithKey("request-a").WithInput(testRequest{250}).Submit(ctx)

	if err != nil || a.ID == b.ID {
		t.Fatal("tenant collision", err)
	}

	if _, err = c.nodes[0].Snapshot(context.Background(), "wrong-tenant", a.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
}

func TestSubmitWithoutKeyCreatesIndependentRuns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cluster, flow := batchWorker(t, func(_ Call, n int) (int, error) { return n * n, nil })
	client := registered(t, cluster.nodes[0], flow)
	tenant := client.ForTenant("demo")
	input := []int{5}

	if _, err := client.ForTenant("").WithInput(input).Submit(ctx); err == nil {
		t.Fatal("submission without tenant succeeded")
	}

	if _, err := tenant.WithKey("").WithInput(input).Submit(ctx); err == nil {
		t.Fatal("an empty request key must not create a new run")
	}

	request := tenant.WithInput(input)
	first, err := request.Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	second, err := request.Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if first.ID == second.ID || first.Tenant != "demo" || second.Tenant != "demo" {
		t.Fatalf("unexpected runs: %s/%s, %s/%s", first.Tenant, first.ID, second.Tenant, second.ID)
	}

	cluster.pump(t, 10)

	for _, run := range []Run[[]int]{first, second} {
		result, err := run.Wait(ctx)

		if err != nil || len(result) != 1 || result[0] != 25 {
			t.Fatalf("run %s: result=%v err=%v", run.ID, result, err)
		}
	}
}

func TestDuplicatesOutOfOrderAndLostAcknowledgements(t *testing.T) {
	w := paymentWorkflow()
	var count atomic.Int32
	c := newCluster(t, []Definition{w}, basicServices(&count)...)
	var acks atomic.Int32
	c.bus.Filter(func(p memoryTransport.Packet) (int, error) {
		var f frame
		_ = json.Unmarshal(p.Body, &f)
		var m message
		_ = json.Unmarshal(f.Body, &m)

		if m.Kind == "ack" && acks.Add(1) < 10 {
			return 0, nil
		}

		return 2, nil
	})
	run := startTest(t, c, w)

	for i := 0; i < 60; i++ {
		c.bus.Reverse()
		c.pump(t, 1)
	}

	if snapshotTest(t, run).State != Succeeded || count.Load() != 1 {
		t.Fatalf("state=%v notifications=%d", snapshotTest(t, run), count.Load())
	}
}

func TestUnknownExternalResultUsesResolveNotExecute(t *testing.T) {
	w := paymentWorkflow()
	var execute, resolve, notify atomic.Int32
	adapter := AdapterFuncs[testRequest, testCharged]{
		ExecuteFunc: func(ctx context.Context, k Invocation, in testRequest) (testCharged, error) {
			execute.Add(1)

			return testCharged{}, errors.New("lost response after charge")
		},
		ResolveFunc: func(ctx context.Context, k Invocation, in testRequest) (testCharged, error) {
			resolve.Add(1)

			return testCharged{"pay", in.Amount}, nil
		},
	}
	svcs := basicServices(&notify)
	svcs[0] = NewService("banker")
	testCharge.On(svcs[0]).
		Bind(func(c Call, in testRequest) (testCharged, error) { return Effect(c, "charge.v1", adapter, in) })
	c := newCluster(t, []Definition{w}, svcs...)
	run := startTest(t, c, w)
	c.pump(t, 40)

	if snapshotTest(t, run).State != Succeeded || execute.Load() != 1 || resolve.Load() != 1 {
		t.Fatalf("status=%+v executes=%d resolves=%d", snapshotTest(t, run), execute.Load(), resolve.Load())
	}
}

func TestIgnoredUncertainEffectCannotBecomeSuccess(t *testing.T) {
	w := paymentWorkflow()
	var notify atomic.Int32
	adapter := AdapterFuncs[testRequest, testCharged]{
		ExecuteFunc: func(context.Context, Invocation, testRequest) (testCharged, error) {
			return testCharged{}, Unknown("unknown", time.Millisecond)
		},
		ResolveFunc: func(context.Context, Invocation, testRequest) (testCharged, error) {
			return testCharged{}, Attention("manual_check")
		},
	}
	svcs := basicServices(&notify)
	svcs[0] = NewService("banker")
	testCharge.On(svcs[0]).Bind(func(c Call, in testRequest) (testCharged, error) {
		_, _ = Effect(c, "charge.v1", adapter, in)

		return testCharged{"fake", 250}, nil
	})
	c := newCluster(t, []Definition{w}, svcs...)
	run := startTest(t, c, w)
	c.pump(t, 30)
	s := snapshotTest(t, run)

	if s.State != RequiresAttention || notify.Load() != 0 {
		t.Fatalf("unexpected success: %+v", s)
	}
}

func TestFinalSuccessDoesNotDependOnNotifier(t *testing.T) {
	w := paymentWorkflow()
	var count atomic.Int32
	svcs := basicServices(&count)
	svcs[2] = NewService("notifier")
	testNotify.On(svcs[2]).
		Bind(func(Call, testCompleted) (Unit, error) { return Unit{}, Retry("push_down", time.Millisecond) })
	c := newCluster(t, []Definition{w}, svcs...)
	run := startTest(t, c, w)
	c.pump(t, 40)

	if snapshotTest(t, run).State != Succeeded {
		t.Fatal(snapshotTest(t, run))
	}
}

func TestConcurrentReplicasFenceHandlers(t *testing.T) {
	w := paymentWorkflow()
	var count atomic.Int32
	var charges atomic.Int32
	svcs := basicServices(&count)
	svcs[0] = NewService("banker")
	testCharge.On(svcs[0]).Bind(func(c Call, in testRequest) (testCharged, error) {
		charges.Add(1)
		time.Sleep(time.Millisecond)

		return testCharged{"pay", in.Amount}, nil
	})
	c := newCluster(t, []Definition{w}, svcs...)
	run := startTest(t, c, w)
	var wg sync.WaitGroup

	for i := 0; i < 16; i++ {
		wg.Add(1)

		go func() { defer wg.Done(); _ = c.nodes[0].Tick(context.Background()) }()
	}

	wg.Wait()
	c.pump(t, 40)

	if charges.Load() != 1 || snapshotTest(t, run).State != Succeeded {
		t.Fatalf("charges=%d status=%+v", charges.Load(), snapshotTest(t, run))
	}
}

func TestWaitContextDoesNotCancelRun(t *testing.T) {
	w := paymentWorkflow()
	var count atomic.Int32
	c := newCluster(t, []Definition{w}, basicServices(&count)...)
	run := startTest(t, c, w)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := run.Wait(ctx)

	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

	c.pump(t, 40)

	if snapshotTest(t, run).State != Succeeded {
		t.Fatal(snapshotTest(t, run))
	}
}

func TestCancelBeforeAnyWorkQuiescesEveryParticipant(t *testing.T) {
	w := paymentWorkflow()
	var count atomic.Int32
	c := newCluster(t, []Definition{w}, basicServices(&count)...)
	run := startTest(t, c, w)

	// Deliver the cancel before any service consumes its start command.
	if err := run.Cancel(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Initiator is not the authority and may still begin work until it receives
	// stop; that race is handled as a settled partial effect, never false undo.
	if err := c.nodes[0].process(context.Background(), c.nodes[0].key(run.Tenant, run.ID), 0, nil); err != nil {
		t.Fatal(err)
	}

	for _, n := range c.nodes[1:] {
		if _, err := c.bus.Drain(context.Background(), n.Service(), n.Receive, 1000); err != nil {
			t.Fatal(err)
		}
	}

	if err := c.nodes[1].process(context.Background(), c.nodes[1].key(run.Tenant, run.ID), 0, nil); err != nil {
		t.Fatal(err)
	}

	for _, n := range c.nodes {
		if _, err := c.bus.Drain(context.Background(), n.Service(), n.Receive, 1000); err != nil {
			t.Fatal(err)
		}
	}

	c.pump(t, 30)

	if s := snapshotTest(t, run); s.State != Cancelled {
		t.Fatalf("cancel did not settle: %+v", s)
	}

	if count.Load() != 0 {
		t.Fatal("notified cancelled run")
	}
}

func TestEffectReplayDoesNotRewriteJournal(t *testing.T) {
	ctx := context.Background()
	op := NewOperation[int, int]("worker", "submit")
	w := MustDefine("replay", "v1", func(b *Builder, in Ref[int]) Plan[int] {
		return Plan[int]{Result: CallTask(b, op, in)}
	})

	for _, want := range []Status{Succeeded, Failed} {
		t.Run(string(want), func(t *testing.T) {
			calls := 0
			provider := AdapterFuncs[int, int]{
				ExecuteFunc: func(_ context.Context, _ Invocation, in int) (int, error) {
					calls++

					if want == Failed {
						return 0, Reject("declined")
					}

					return in, nil
				},
			}
			handler := func(call Call, in int) (int, error) {
				if call.Attempt() == 1 {
					_, _ = Effect(call, "submit", provider, in)

					return 0, Retry("retry_step", time.Millisecond)
				}

				return Effect(call, "submit", provider, in)
			}
			workerService := NewService("worker")
			op.On(workerService).Bind(handler)
			c := newCluster(t, []Definition{w}, workerService)
			n := c.nodes[0]
			run, err := registered(t, n, w).ForTenant("tenant").WithKey("key").WithInput(42).Submit(ctx)
			if err != nil {
				t.Fatal(err)
			}

			c.pump(t, 2)
			s, err := run.Snapshot(ctx)

			if err != nil || s.State != want || (want == Succeeded && string(s.Result) != "42") {
				t.Fatalf("want %s, got %+v, err = %v", want, s, err)
			}

			// Submit, two claims and completions, one intent and one provider outcome.
			row, err := n.cfg.Store.Get(ctx, n.key(run.Tenant, run.ID))

			if err != nil || calls != 1 || row.Revision != 7 {
				t.Fatalf("calls = %d, revision = %d, err = %v", calls, row.Revision, err)
			}
		})
	}
}
