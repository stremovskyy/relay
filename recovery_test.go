package relay

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stremovskyy/relay/store"
)

type brokenStore struct {
	store.Store

	failed atomic.Bool
}

func (s *brokenStore) Update(c context.Context, k store.Key, f func(store.Transaction) error) error {
	if s.failed.Load() {
		return errors.New("injected database unavailable")
	}

	return s.Store.Update(c, k, f)
}

func TestLostJournalAfterExternalCommitRecoversOnNewReplica(t *testing.T) {
	w := paymentWorkflow()
	var notifications, executes, resolves atomic.Int32
	svcs := basicServices(&notifications)
	var failing *brokenStore
	adapter := AdapterFuncs[testRequest, testCharged]{
		ExecuteFunc: func(context.Context, Invocation, testRequest) (testCharged, error) {
			executes.Add(1)
			failing.failed.Store(true)

			return testCharged{"committed", 250}, nil
		},
		ResolveFunc: func(context.Context, Invocation, testRequest) (testCharged, error) {
			resolves.Add(1)

			return testCharged{"committed", 250}, nil
		},
	}
	svcs[0] = NewService("banker")
	testCharge.On(svcs[0]).
		Bind(func(c Call, in testRequest) (testCharged, error) { return Effect(c, "capture", adapter, in) })
	c := newCluster(t, []Definition{w}, svcs...)
	failing = &brokenStore{Store: c.nodes[0].cfg.Store}
	c.nodes[0].cfg.Store = failing
	run := startTest(t, c, w)

	if err := c.nodes[0].Tick(context.Background()); err == nil {
		t.Fatal("expected journal outage after external commit")
	}

	failing.failed.Store(false)
	c.clock.Advance(2 * time.Second)
	replacement, err := NewNode(c.nodes[0].cfg).Service(svcs[0]).Build()
	if err != nil {
		t.Fatal(err)
	}

	c.nodes[0] = replacement
	run.node = replacement
	c.pump(t, 50)

	if got := snapshotTest(t, run); got.State != Succeeded || executes.Load() != 1 || resolves.Load() != 1 {
		t.Fatalf("state=%+v execute=%d resolve=%d", got, executes.Load(), resolves.Load())
	}
}

func TestEachProducesOrderedResultsAndCompletesJoin(t *testing.T) {
	op := NewOperation[int, int]("worker", "double").ReadOnly()
	w := MustDefine(
		"each",
		"v1",
		func(b *Builder, in Ref[[]int]) Plan[[]int] { return Plan[[]int]{Result: Each(b, op, in)} },
	)
	var calls atomic.Int32
	workerService := NewService("worker")

	op.On(workerService).Bind(func(c Call, in int) (int, error) { calls.Add(1); return in * 2, nil })
	c := newCluster(
		t,
		[]Definition{w},

		workerService,
	)
	run, err := registered(t, c.nodes[0], w).ForTenant("tenant").
		WithKey("items").
		WithInput([]int{3, 1, 9, 2}).
		Submit(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 30)
	out, err := run.Wait(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	raw, _ := json.Marshal(out)

	if string(raw) != "[6,2,18,4]" || calls.Load() != 4 {
		t.Fatalf("out=%v calls=%d", out, calls.Load())
	}
}

func TestEachFailureCompensatesOnlySuccessfulChildren(t *testing.T) {
	op := NewOperation[int, int]("worker", "allocate").Reversible()
	w := MustDefine("each-recovery", "v1", func(b *Builder, in Ref[[]int]) Plan[[]int] {
		return Plan[[]int]{Result: Each(b, op, in), OnFailure: Compensate}
	})
	var undos atomic.Int32
	worker := NewService("worker")
	op.On(worker).Bind(func(c Call, in int) (int, error) {
		if in == 2 {
			return 0, Reject("no_capacity")
		}

		return in * 10, nil
	}).WithCompensation(func(c Call, in Compensation[int, int]) (Unit, error) {
		if in.Input == 2 {
			t.Error("compensated rejected child")
		}

		undos.Add(1)

		return Unit{}, nil
	})
	c := newCluster(t, []Definition{w}, worker)
	run, err := registered(t, c.nodes[0], w).ForTenant("t").
		WithKey("k").
		WithInput([]int{1, 2, 3}).
		Submit(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 40)
	snap, err := run.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if snap.State != Compensated || undos.Load() != 2 {
		t.Fatalf("state=%+v undos=%d", snap, undos.Load())
	}
}

type pair struct {
	Left  string `json:"left"`
	Right string `json:"right"`
}

func TestNoCompensationBeforeAllStartedBranchesAreResolved(t *testing.T) {
	left := NewOperation[string, string]("storage", "create").Reversible()
	right := NewOperation[string, string]("search", "create").Reversible()
	finish := NewOperation[pair, string]("workspace", "activate").ReadOnly()
	w := MustDefine("workspace", "v1", func(b *Builder, in Ref[string]) Plan[string] {
		l := CallTask(b, left, in)
		r := CallTask(b, right, in)

		return Plan[string]{
			Result:    CallTask(b, finish, Object[pair](b, map[string]Action{"left": l, "right": r})),
			OnFailure: Compensate,
		}
	})
	var settled atomic.Bool
	var undone atomic.Int32
	adapter := AdapterFuncs[string, string]{ExecuteFunc: func(context.Context, Invocation, string) (string, error) {
		return "", Unknown("created_response_lost", time.Millisecond)
	}, ResolveFunc: func(context.Context, Invocation, string) (string, error) {
		if !settled.Load() {
			return "", Unknown("still_resolving", time.Millisecond)
		}

		return "storage", nil
	}}
	workspaceService := NewService("workspace")
	finish.On(workspaceService).
		Bind(func(Call, pair) (string, error) { t.Error("activated failed workspace"); return "", nil })
	storageService := NewService("storage")
	left.On(storageService).
		Bind(func(c Call, in string) (string, error) { return Effect(c, "create", adapter, in) }).
		WithCompensation(func(Call, Compensation[string, string]) (Unit, error) { undone.Add(1); return Unit{}, nil })
	searchService := NewService("search")
	right.On(searchService).
		Bind(func(Call, string) (string, error) { return "", Reject("no_capacity") }).
		WithCompensation(func(Call, Compensation[string, string]) (Unit, error) {
			t.Error("undo of rejected creation")

			return Unit{}, nil
		})
	c := newCluster(
		t,
		[]Definition{w},
		workspaceService,
		storageService,
		searchService,
	)
	run, err := registered(t, c.nodes[0], w).ForTenant("t").
		WithKey("k").
		WithInput("workspace").
		Submit(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 6)

	if undone.Load() != 0 {
		t.Fatal("compensation started while external outcome unknown")
	}

	settled.Store(true)
	c.pump(t, 60)
	snap, err := run.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if snap.State != Compensated || undone.Load() != 1 {
		t.Fatalf("snapshot=%+v undo=%d", snap, undone.Load())
	}
}

func TestHandlerPanicParksRun(t *testing.T) {
	w := paymentWorkflow()
	var notifications atomic.Int32
	svcs := basicServices(&notifications)
	svcs[0] = NewService("banker")
	testCharge.On(svcs[0]).Bind(func(Call, testRequest) (testCharged, error) { panic("sensitive failure detail") })
	c := newCluster(t, []Definition{w}, svcs...)
	run := startTest(t, c, w)
	c.pump(t, 20)
	s := snapshotTest(t, run)

	if s.State != RequiresAttention {
		t.Fatal(s)
	}

	for _, step := range s.Steps {
		if step.Code == "sensitive failure detail" {
			t.Fatal("panic details leaked")
		}
	}
}

func TestClosedAndZeroCallCannotExecuteEffect(t *testing.T) {
	var held Call
	var calls atomic.Int32
	adapter := AdapterFuncs[testRequest, testCharged]{
		ExecuteFunc: func(context.Context, Invocation, testRequest) (testCharged, error) {
			calls.Add(1)

			return testCharged{}, nil
		},
	}
	_, err := Effect(Call{}, "charge", adapter, testRequest{})

	if !errors.Is(err, ErrInvalidCall) {
		t.Fatal(err)
	}

	w := paymentWorkflow()
	var notification atomic.Int32
	svcs := basicServices(&notification)
	svcs[0] = NewService("banker")
	testCharge.On(svcs[0]).
		Bind(func(c Call, in testRequest) (testCharged, error) { held = c; return testCharged{"p", in.Amount}, nil })
	c := newCluster(t, []Definition{w}, svcs...)
	startTest(t, c, w)
	c.pump(t, 20)
	_, err = Effect(held, "charge", adapter, testRequest{})

	if !errors.Is(err, ErrInvalidCall) || calls.Load() != 0 {
		t.Fatalf("err=%v effects=%d", err, calls.Load())
	}
}

func TestEarlySignalIsDurableAndConflictingDuplicateRejected(t *testing.T) {
	op := NewOperation[string, string]("worker", "wait").ReadOnly()
	w := MustDefine(
		"signal",
		"v1",
		func(b *Builder, in Ref[string]) Plan[string] { return Plan[string]{Result: CallTask(b, op, in)} },
	)
	workerService := NewService("worker")
	op.On(workerService).
		Bind(func(c Call, in string) (string, error) { return Await[string](c, "callback", time.Second) })
	c := newCluster(
		t,
		[]Definition{w},
		workerService,
	)
	run, err := registered(t, c.nodes[0], w).ForTenant("t").WithKey("k").WithInput("input").Submit(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	id := w.Definition().Result

	if err = c.nodes[0].Signal(context.Background(), run.Tenant, run.ID, id, "callback", "event-1", "done"); err != nil {
		t.Fatal(err)
	}

	if err = c.nodes[0].Signal(context.Background(), run.Tenant, run.ID, id, "callback", "event-1", "changed"); !errors.Is(
		err,
		ErrConflict,
	) {
		t.Fatal(err)
	}

	c.pump(t, 10)
	out, err := run.Wait(context.Background())

	if err != nil || out != "done" {
		t.Fatal(out, err)
	}
}

func TestUnknownAcknowledgementCannotCreateRun(t *testing.T) {
	w := paymentWorkflow()
	var notify atomic.Int32
	c := newCluster(t, []Definition{w}, basicServices(&notify)...)
	id := digest([]byte("missing"))
	m := message{
		Protocol:  1,
		ID:        "receipts:1",
		Kind:      "ack",
		Namespace: "test",
		Source:    "receipts",
		Target:    "banker",
		Tenant:    "t",
		Run:       id,
		Origin:    "banker",
		PlanHash:  w.Definition().Hash,
		InputHash: digest([]byte("input")),
		Ack:       "banker:1",
	}
	body, err := c.nodes[1].pack(m)
	if err != nil {
		t.Fatal(err)
	}

	if err = c.nodes[0].Receive(context.Background(), body); err != nil {
		t.Fatal(err)
	}

	if _, err = c.nodes[0].cfg.Store.Get(context.Background(), c.nodes[0].key("t", id)); !errors.Is(
		err,
		store.ErrNotFound,
	) {
		t.Fatal("ack created state", err)
	}
}

func TestPartialRejectedAndUnknownEffectsDoNotSettle(t *testing.T) {
	w := paymentWorkflow()
	var notify atomic.Int32
	svcs := basicServices(&notify)
	unknown := AdapterFuncs[testRequest, testCharged]{
		ExecuteFunc: func(context.Context, Invocation, testRequest) (testCharged, error) {
			return testCharged{}, Unknown("maybe_paid", time.Millisecond)
		},
	}
	rejectedEffect := AdapterFuncs[testRequest, testCharged]{
		ExecuteFunc: func(context.Context, Invocation, testRequest) (testCharged, error) {
			return testCharged{}, Reject("declined")
		},
	}
	svcs[0] = NewService("banker")
	testCharge.On(svcs[0]).Bind(func(c Call, in testRequest) (testCharged, error) {
		_, _ = Effect(c, "first", unknown, in)
		_, err := Effect(c, "second", rejectedEffect, in)

		return testCharged{}, err
	})
	c := newCluster(t, []Definition{w}, svcs...)
	run := startTest(t, c, w)
	c.pump(t, 30)

	if s := snapshotTest(t, run); s.State != RequiresAttention {
		t.Fatal(s)
	}
}

func TestNotifierCanResumeAfterMainSuccess(t *testing.T) {
	w := paymentWorkflow()
	var notifications atomic.Int32
	var recovered atomic.Bool
	svcs := basicServices(&notifications)
	svcs[2] = NewService("notifier")
	testNotify.On(svcs[2]).Bind(func(Call, testCompleted) (Unit, error) {
		if !recovered.Load() {
			return Unit{}, Attention("push_operator_needed")
		}

		notifications.Add(1)

		return Unit{}, nil
	})
	c := newCluster(t, []Definition{w}, svcs...)
	run := startTest(t, c, w)
	c.pump(t, 30)

	if snapshotTest(t, run).State != Succeeded {
		t.Fatal(snapshotTest(t, run))
	}

	recovered.Store(true)
	var stepID string

	for _, s := range w.Definition().Nodes {
		if s.After {
			stepID = s.ID
		}
	}

	if err := c.nodes[2].Resume(context.Background(), run.Tenant, run.ID, stepID); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 20)

	if notifications.Load() != 1 || snapshotTest(t, run).State != Succeeded {
		t.Fatal("notification did not recover independently")
	}
}

func TestProviderIdempotencyWindowStopsUnsafeLateExecute(t *testing.T) {
	w := paymentWorkflow()
	var notifications, executes atomic.Int32
	svcs := basicServices(&notifications)
	provider := AdapterFuncs[testRequest, testCharged]{
		ExecuteFunc: func(context.Context, Invocation, testRequest) (testCharged, error) {
			executes.Add(1)

			return testCharged{}, Retry("safe_but_not_forever", time.Millisecond)
		},
	}
	svcs[0] = NewService("banker")
	testCharge.On(svcs[0]).Bind(func(c Call, in testRequest) (testCharged, error) {
		return (EffectClient[testRequest, testCharged]{Name: "provider", Adapter: provider, MaximumExecuteAge: time.Millisecond}).Do(
			c,
			in,
		)
	})
	c := newCluster(t, []Definition{w}, svcs...)
	run := startTest(t, c, w)
	c.pump(t, 30)

	if executes.Load() != 1 || snapshotTest(t, run).State != RequiresAttention {
		t.Fatalf("execute=%d state=%+v", executes.Load(), snapshotTest(t, run))
	}
}

func TestIgnoredAwaitCannotReportSuccess(t *testing.T) {
	op := NewOperation[string, string]("worker", "wait").ReadOnly()
	w := MustDefine(
		"signal-gate",
		"v1",
		func(b *Builder, in Ref[string]) Plan[string] { return Plan[string]{Result: CallTask(b, op, in)} },
	)
	workerService := NewService("worker")
	op.On(workerService).Bind(func(c Call, in string) (string, error) {
		_, _ = Await[string](c, "callback", 20*time.Millisecond)

		return "fake", nil
	})
	c := newCluster(t, []Definition{w}, workerService)
	run, err := registered(t, c.nodes[0], w).ForTenant("t").WithKey("k").WithInput("in").Submit(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 30)
	snap, err := run.Snapshot(context.Background())

	if err != nil || snap.State != RequiresAttention {
		t.Fatal(snap, err)
	}
}

func TestCancellationFencesNewEffectsAndReconcilesPriorIntent(t *testing.T) {
	ctx := context.Background()
	charge := NewOperation[int, int]("bank", "charge")
	receipt := NewOperation[int, int]("bank", "receipt")
	w := MustDefine("pay", "v1", func(b *Builder, in Ref[int]) Plan[int] {
		return Plan[int]{Result: CallTask(b, receipt, CallTask(b, charge, in))}
	})

	for _, scenario := range []string{"before-retry", "during-handler", "unknown", "safe-retry"} {
		t.Run(scenario, func(t *testing.T) {
			var run Run[int]
			var key string
			var executes, resolves int
			adapter := AdapterFuncs[int, int]{
				ExecuteFunc: func(_ context.Context, inv Invocation, in int) (int, error) {
					executes++
					key = inv.Key

					if scenario == "safe-retry" {
						return 0, Retry("idempotent_replay_allowed", time.Millisecond)
					}

					return 0, Unknown("response_lost", time.Millisecond)
				},
				ResolveFunc: func(_ context.Context, inv Invocation, in int) (int, error) {
					resolves++

					if key == "" || inv.Key != key {
						t.Error("lookup changed operation identity")
					}

					return in, nil
				},
			}
			svc := NewService("bank")
			charge.On(svc).Bind(func(c Call, in int) (int, error) {
				if scenario == "before-retry" && c.Attempt() == 1 {
					return 0, Retry("unavailable_before_intent", time.Millisecond)
				}

				if scenario == "during-handler" {
					if err := run.Cancel(ctx); err != nil {
						t.Fatal(err)
					}
				}

				return Effect(c, "charge", adapter, in)
			})
			receipt.On(svc).Bind(func(Call, int) (int, error) {
				t.Error("started receipt after cancellation")

				return 0, nil
			})
			c := newCluster(t, []Definition{w}, svc)
			var err error
			run, err = registered(t, c.nodes[0], w).ForTenant("tenant").WithKey("pay").WithInput(100).Submit(ctx)
			if err != nil {
				t.Fatal(err)
			}

			c.pump(t, 1)

			if scenario != "during-handler" {
				if err := run.Cancel(ctx); err != nil {
					t.Fatal(err)
				}
			}

			c.nodes[0], err = NewNode(c.nodes[0].cfg).Service(svc).Build()
			if err != nil {
				t.Fatal(err)
			}

			c.pump(t, 5)
			s, err := run.Snapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}

			if scenario == "unknown" || scenario == "safe-retry" {
				if executes != 1 || resolves != 1 || s.Code != "partial_effects_require_business_recovery" ||
					s.State != RequiresAttention {
					t.Fatalf("executes=%d resolves=%d snapshot=%+v", executes, resolves, s)
				}
			} else if executes != 0 || resolves != 0 || s.State != Cancelled {
				t.Fatalf("executes=%d resolves=%d snapshot=%+v", executes, resolves, s)
			}
		})
	}
}
