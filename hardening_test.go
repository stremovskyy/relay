package relay

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stremovskyy/relay/store"
	memoryStore "github.com/stremovskyy/relay/store/memory"
	memoryTransport "github.com/stremovskyy/relay/transport/memory"
)

func TestIgnoredEffectInputConflictCannotSucceed(t *testing.T) {
	op := NewOperation[int, int]("worker", "charge")
	w := MustDefine(
		"guard",
		"v1",
		func(b *Builder, in Ref[int]) Plan[int] { return Plan[int]{Result: CallTask(b, op, in)} },
	)
	var executions atomic.Int32
	a := AdapterFuncs[int, int]{
		ExecuteFunc: func(_ context.Context, _ Invocation, in int) (int, error) { executions.Add(1); return in, nil },
	}
	workerService := NewService("worker")
	op.On(workerService).Bind(func(call Call, in int) (int, error) {
		out, err := Effect(call, "charge", a, in)
		if err != nil {
			return 0, err
		}

		_, _ = Effect(call, "charge", a, in+1) // accidental ignored contract failure

		return out, nil
	})
	c := newCluster(t, []Definition{w}, workerService)
	run, err := registered(t, c.nodes[0], w).ForTenant("t").WithKey("k").WithInput(10).Submit(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 20)
	s, err := run.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if s.State != RequiresAttention || executions.Load() != 1 {
		t.Fatalf("state=%s effects=%d; ignored conflict accepted", s.State, executions.Load())
	}
}

func TestIgnoredLocalFailureCannotSucceed(t *testing.T) {
	op := NewOperation[int, int]("worker", "local")
	w := MustDefine(
		"guard-local",
		"v1",
		func(b *Builder, in Ref[int]) Plan[int] { return Plan[int]{Result: CallTask(b, op, in)} },
	)
	workerService := NewService("worker")
	op.On(workerService).Bind(func(call Call, in int) (int, error) {
		_, _ = Local(
			call,
			"insert",

			func(Transaction) (int, error) { t.Error("memory store must not run SQL callback"); return 0, nil },
		)

		return in, nil
	})
	c := newCluster(t, []Definition{w}, workerService)
	run, err := registered(t, c.nodes[0], w).ForTenant("t").WithKey("k").WithInput(10).Submit(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 20)
	s, err := run.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if s.State != RequiresAttention {
		t.Fatalf("state=%s; ignored local error accepted", s.State)
	}
}

func TestIgnoredInvalidEarlySignalCannotSucceed(t *testing.T) {
	op := NewOperation[int, int]("worker", "wait").ReadOnly()
	w := MustDefine(
		"guard-signal",
		"v1",
		func(b *Builder, in Ref[int]) Plan[int] { return Plan[int]{Result: CallTask(b, op, in)} },
	)
	workerService := NewService("worker")
	op.On(workerService).Bind(func(call Call, in int) (int, error) {
		_, _ = Await[string](call, "callback", time.Second)

		return in, nil
	})
	c := newCluster(t, []Definition{w}, workerService)
	run, err := registered(t, c.nodes[0], w).ForTenant("t").WithKey("k").WithInput(10).Submit(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if err = c.nodes[0].Signal(context.Background(), run.Tenant, run.ID, w.Definition().Result, "callback", "event", 99); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 20)
	s, err := run.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if s.State != RequiresAttention {
		t.Fatalf("state=%s; invalid signal ignored", s.State)
	}
}

func TestEachPublishesAttentionAndResumeClearsIt(t *testing.T) {
	op := NewOperation[int, int]("worker", "item").ReadOnly()
	w := MustDefine(
		"group-attention",
		"v1",
		func(b *Builder, in Ref[[]int]) Plan[[]int] { return Plan[[]int]{Result: Each(b, op, in)} },
	)
	var repaired atomic.Bool
	workerService := NewService("worker")
	op.On(workerService).Bind(func(_ Call, in int) (int, error) {
		if !repaired.Load() {
			return 0, Attention("needs_operator")
		}

		return in, nil
	})
	c := newCluster(t, []Definition{w}, workerService)
	run, err := registered(t, c.nodes[0], w).ForTenant("t").
		WithKey("k").
		WithInput([]int{1}).
		Submit(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 10)
	s, err := run.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if s.State != RequiresAttention {
		t.Fatalf("parked child hidden by parent: %+v", s)
	}

	child := w.Definition().Result + "/item/000000"

	if s.Steps[child].State != string(attention) {
		t.Fatalf("child snapshot is stale: %+v", s.Steps[child])
	}

	repaired.Store(true)

	if err = c.nodes[0].Resume(context.Background(), run.Tenant, run.ID, child); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 20)
	s, err = run.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if s.State != Succeeded {
		t.Fatalf("resumed group is not successful: %+v", s)
	}
}

func TestCancelledFinalFanoutNeverNotifies(t *testing.T) {
	for _, remote := range []bool{false, true} {
		name := "local"

		if remote {
			name = "remote"
		}

		t.Run(name, func(t *testing.T) {
			op := NewOperation[int, int]("worker", "allocate").Reversible()
			target := "worker"

			if remote {
				target = "notifier"
			}

			notify := NewOperation[[]int, Unit](target, "notify")
			w := MustDefine("cancel-fanout", "v1", func(b *Builder, in Ref[[]int]) Plan[[]int] {
				result := Each(b, op, in)

				return Plan[[]int]{
					Result:       result,
					AfterSuccess: []Action{CallTask(b, notify, result)},
					OnFailure:    Compensate,
				}
			})
			var settled atomic.Bool
			var sent, undos atomic.Int32
			adapter := AdapterFuncs[int, int]{ExecuteFunc: func(context.Context, Invocation, int) (int, error) {
				return 0, Unknown("lost_response", time.Millisecond)
			}, ResolveFunc: func(_ context.Context, _ Invocation, in int) (int, error) {
				if !settled.Load() {
					return 0, Unknown("resolving", time.Millisecond)
				}

				return in, nil
			}}
			worker := NewService("worker")
			op.On(worker).Bind(func(call Call, in int) (int, error) {
				return Effect(call, "create", adapter, in)
			}).WithCompensation(func(Call, Compensation[int, int]) (Unit, error) {
				undos.Add(1)

				return Unit{}, nil
			})

			svcs := []*Service{worker}
			notifier := worker

			if remote {
				notifier = NewService("notifier")
				svcs = append(svcs, notifier)
			}

			notify.On(notifier).Bind(func(Call, []int) (Unit, error) { sent.Add(1); return Unit{}, nil })
			c := newCluster(t, []Definition{w}, svcs...)
			run, err := registered(t, c.nodes[0], w).ForTenant("t").
				WithKey("k").
				WithInput([]int{1}).
				Submit(context.Background())
			if err != nil {
				t.Fatal(err)
			}

			c.pump(t, 1)

			if err = run.Cancel(context.Background()); err != nil {
				t.Fatal(err)
			}

			settled.Store(true)
			c.pump(t, 40)
			s, err := run.Snapshot(context.Background())
			if err != nil {
				t.Fatal(err)
			}

			if s.State != Compensated || undos.Load() != 1 || sent.Load() != 0 {
				t.Fatalf("state=%s undos=%d notifications=%d", s.State, undos.Load(), sent.Load())
			}
		})
	}
}

func TestInvalidFailureKindIsNotTreatedAsRetry(t *testing.T) {
	f := failure(&Failure{Kind: "typo", Code: "accidental"}, NeedsAttention)

	if f.Kind != NeedsAttention {
		t.Fatalf("unknown kind accepted: %+v", f)
	}
}

func TestConcurrentManagedOperationsFailClosed(t *testing.T) {
	op := NewOperation[int, int]("worker", "effect")
	w := MustDefine(
		"concurrent-call",
		"v1",
		func(b *Builder, in Ref[int]) Plan[int] { return Plan[int]{Result: CallTask(b, op, in)} },
	)
	started, release := make(chan struct{}), make(chan struct{})
	var effects atomic.Int32
	a := AdapterFuncs[int, int]{ExecuteFunc: func(_ context.Context, _ Invocation, in int) (int, error) {
		effects.Add(1)
		close(started)
		<-release

		return in, nil
	}}
	workerService := NewService("worker")
	op.On(workerService).Bind(func(call Call, in int) (int, error) {
		done := make(chan error, 1)
		go func() { _, err := Effect(call, "effect", a, in); done <- err }()
		<-started
		_, _ = Effect(call, "effect", a, in)
		close(release)

		if err := <-done; err != nil {
			return 0, err
		}

		return in, nil
	})
	c := newCluster(t, []Definition{w}, workerService)
	run, err := registered(t, c.nodes[0], w).ForTenant("t").WithKey("k").WithInput(1).Submit(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 10)
	s, err := run.Snapshot(context.Background())

	if err != nil || s.State != RequiresAttention || effects.Load() != 1 {
		t.Fatal(s, effects.Load(), err)
	}
}

func TestPersistedNullIsReportedAsCorruption(t *testing.T) {
	w := paymentWorkflow()
	var notify atomic.Int32
	c := newCluster(t, []Definition{w}, basicServices(&notify)...)
	run := startTest(t, c, w)
	err := c.nodes[0].cfg.Store.Update(
		context.Background(),
		c.nodes[0].key(run.Tenant, run.ID),

		func(tx store.Transaction) error { tx.Record().Data = []byte("null"); return nil },
	)
	if err != nil {
		t.Fatal(err)
	}

	if _, err = run.Snapshot(context.Background()); !errors.Is(err, ErrCorruptState) {
		t.Fatal(err)
	}

	if _, err = c.nodes[0].Inspect(context.Background(), run.Tenant, run.ID); !errors.Is(err, ErrCorruptState) {
		t.Fatal(err)
	}

	if err = c.nodes[0].Tick(context.Background()); !errors.Is(err, ErrCorruptState) {
		t.Fatal(err)
	}
}

func TestTypedNilDependenciesAreRejected(t *testing.T) {
	var journal *memoryStore.Store
	_, err := NewNode(Config{
		Namespace:         "test",
		Service:           "worker",
		Store:             journal,
		Transport:         memoryTransport.New(),
		UnsafeDevelopment: true,
	}).Build()
	if err == nil {
		t.Fatal("typed nil store accepted")
	}

	var server *struct{}
	invalid := BindService(
		"worker",
		server,

		func(*Service) { t.Fatal("binding evaluated for nil server") },
	)
	_, err = NewNode(Config{
		Namespace:         "test",
		Service:           "worker",
		Store:             memoryStore.New(),
		Transport:         memoryTransport.New(),
		UnsafeDevelopment: true,
	}).Service(invalid).Build()
	if err == nil {
		t.Fatal("typed nil service accepted")
	}
}
