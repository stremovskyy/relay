package relay

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stremovskyy/relay/store"
)

func batchWorker(t *testing.T, handler func(Call, int) (int, error)) (*cluster, Workflow[[]int, []int]) {
	t.Helper()
	op := Op[int, int]("worker", "item", "v1", ReadOnly())
	w := MustDefine("batch", "v1", func(b *Builder, in Ref[[]int]) Plan[[]int] {
		return Plan[[]int]{Result: Each(b, op, in)}
	})

	return newCluster(t, []Definition{w}, Provide("worker", Bind(op, handler))), w
}

type observedScan struct {
	store.Store

	scanned chan struct{}
}

func (s observedScan) Due(ctx context.Context, ns, service string, limit int) ([]store.Key, error) {
	keys, err := s.Store.Due(ctx, ns, service, limit)

	select {
	case s.scanned <- struct{}{}:
	default:
	}

	return keys, err
}

func TestServeUsesFreeSlotsWithoutWaitingForPollOrSlowSibling(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	started := make(chan int, 8)
	release := make(chan struct{})
	var active, peak atomic.Int32
	c, w := batchWorker(t, func(call Call, i int) (int, error) {
		count := active.Add(1)
		defer active.Add(-1)

		for p := peak.Load(); count > p && !peak.CompareAndSwap(p, count); p = peak.Load() {
		}

		started <- i

		if i == 0 {
			select {
			case <-release:
			case <-call.Context().Done():
				return 0, call.Context().Err()
			}
		}

		return i * 2, nil
	})
	n := c.nodes[0]
	n.cfg.Concurrency = 2
	n.cfg.PollInterval = time.Hour
	scanned := make(chan struct{}, 1)
	n.cfg.Store = observedScan{n.cfg.Store, scanned}
	done := make(chan error, 1)
	go func() { done <- n.Serve(ctx) }()
	defer func() {
		cancel()

		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()

	select {
	case <-scanned:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	input := []int{0, 1, 2, 3, 4, 5}
	run, err := Start(ctx, n, w, Key{"t", "k"}, input)
	if err != nil {
		t.Fatal(err)
	}

	var seen []int

	for range input {
		select {
		case i := <-started:
			seen = append(seen, i)
		case <-ctx.Done():
			t.Fatalf("work stalled with one slow child: %v", seen)
		}
	}

	close(release)
	slices.Sort(seen)
	got, err := run.Wait(ctx)

	if err != nil || !slices.Equal(seen, input) || !slices.Equal(got, []int{0, 2, 4, 6, 8, 10}) || peak.Load() != 2 {
		t.Fatalf("seen=%v result=%v peak=%d err=%v", seen, got, peak.Load(), err)
	}
}

func TestBatchClaimAndCompletionFenceEachChild(t *testing.T) {
	ctx := context.Background()
	c, w := batchWorker(t, func(_ Call, in int) (int, error) { return in, nil })
	n := c.nodes[0]
	run, err := Start(ctx, n, w, Key{"t", "k"}, []int{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}

	key := n.key(run.Tenant, run.ID)
	var tasks []attempt
	err = n.update(ctx, key, nil, func(s *runState, tx store.Transaction) error {
		var err error
		tasks, err = n.claimTasks(s, tx.Now().UnixMilli(), 3)

		return err
	})

	if err != nil || len(tasks) != 3 {
		t.Fatalf("claimed %d tasks: %v", len(tasks), err)
	}

	var results []*taskResult

	for _, a := range tasks {
		results = append(results, n.execute(ctx, key, a))
	}

	// A replacement has already claimed the middle step. Its stale result
	// must not drop valid siblings or overwrite the newer fencing token.
	err = n.update(ctx, key, nil, func(s *runState, tx store.Transaction) error {
		s.Tasks[tasks[1].task.ID].Token++

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err = n.complete(ctx, key, results, true); err != nil {
		t.Fatal(err)
	}

	row, err := n.cfg.Store.Get(ctx, key)

	if err != nil || row.Revision != 4 {
		t.Fatalf("expected a single completion commit: %d, %v", row.Revision, err)
	}

	s, err := n.decodeState(row)
	if err != nil {
		t.Fatal(err)
	}

	for i, a := range tasks {
		task := s.Tasks[a.task.ID]
		if i == 1 {
			if task.Phase != executing || task.Token != 2 || len(task.Output) != 0 {
				t.Fatalf("stale writer changed the replacement: %+v", task)
			}
		} else if task.Phase != success {
			t.Fatalf("lost valid sibling: %+v", task)
		}
	}

	c.clock.Advance(2 * time.Second)
	c.pump(t, 1)
	got, err := run.Snapshot(ctx)

	if err != nil || got.State != Succeeded || string(got.Result) != "[1,2,3]" ||
		got.Steps[tasks[1].task.ID].Attempt != 2 {
		t.Fatalf("recovery failed: %+v %v", got, err)
	}
}

func TestBatchJournalFailureReclaimsUncommittedResults(t *testing.T) {
	ctx := context.Background()
	var journal *brokenStore
	var calls atomic.Int32
	c, w := batchWorker(t, func(call Call, i int) (int, error) {
		calls.Add(1)

		if call.Attempt() == 1 {
			journal.failed.Store(true)
		}

		return i, nil
	})
	n := c.nodes[0]
	journal = &brokenStore{Store: n.cfg.Store}
	n.cfg.Store = journal
	r, err := Start(ctx, n, w, Key{"t", "k"}, []int{2, 1})
	if err != nil {
		t.Fatal(err)
	}

	k := n.key(r.Tenant, r.ID)

	if err := n.process(ctx, k, 2, make(chan int, 2)); err == nil {
		t.Fatal("completion outage was swallowed")
	}

	journal.failed.Store(false)
	row, err := journal.Get(ctx, k)

	if err != nil || row.Revision != 2 {
		t.Fatalf("only start and claim should have committed: %d %v", row.Revision, err)
	}

	c.clock.Advance(2 * time.Second)
	c.pump(t, 2)
	got, err := r.Snapshot(ctx)

	if err != nil || got.State != Succeeded || string(got.Result) != "[2,1]" || calls.Load() != 4 {
		t.Fatalf("expected both children to recover: %+v calls=%d err=%v", got, calls.Load(), err)
	}
}

func TestReplayAndStaleScansDoNotRewriteJournal(t *testing.T) {
	ctx := context.Background()
	c, w := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]
	key := Key{"t", "k"}
	run, err := Start(ctx, n, w, key, []int{3})
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 1)

	if _, err = Start(ctx, n, w, key, []int{3}); err != nil {
		t.Fatal(err)
	}

	k := n.key(run.Tenant, run.ID)

	if err = n.process(ctx, k, 1, nil); err != nil {
		t.Fatal(err)
	}

	row, err := n.cfg.Store.Get(ctx, k)

	if err != nil || row.Revision != 3 {
		t.Fatalf("expected only start, claim and finish: revision=%d err=%v", row.Revision, err)
	}
}

func TestBatchCancellationStopsAllNewEffects(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	started := make(chan struct{}, 3)
	resume := make(chan struct{})
	var effects atomic.Int32
	adapter := AdapterFuncs[int, int]{
		ExecuteFunc: func(context.Context, Invocation, int) (int, error) {
			effects.Add(1)

			return 1, nil
		},
	}
	op := Op[int, int]("worker", "update", "v1")
	w := MustDefine("cancel-batch", "v1", func(b *Builder, in Ref[[]int]) Plan[[]int] {
		return Plan[[]int]{Result: Each(b, op, in)}
	})
	c := newCluster(t, []Definition{w}, Provide("worker", Bind(op, func(call Call, i int) (int, error) {
		started <- struct{}{}

		select {
		case <-resume:
			return Effect(call, "update", adapter, i)
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	})))
	n := c.nodes[0]
	r, err := Start(ctx, n, w, Key{"t", "cancel"}, []int{1, 2, 3, 4})
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- n.process(ctx, n.key(r.Tenant, r.ID), 3, make(chan int, 3)) }()

	for range 3 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	if err := r.Cancel(ctx); err != nil {
		t.Fatal(err)
	}

	close(resume)

	if err := <-done; err != nil {
		t.Fatal(err)
	}

	snap, err := r.Snapshot(ctx)

	if err != nil || snap.State != Cancelled || effects.Load() != 0 {
		t.Fatalf("snapshot=%+v effects=%d err=%v", snap, effects.Load(), err)
	}
}

func TestClaimReportsCollectionOnceAndDuplicateDeliveryStillAcks(t *testing.T) {
	ctx := context.Background()
	item := Op[int, int]("worker", "item", "v1", ReadOnly())
	join := Op[[]int, int]("join", "count", "v1", ReadOnly())
	w := MustDefine("remote", "v1", func(b *Builder, in Ref[[]int]) Plan[int] {
		return Plan[int]{Result: CallTask(b, join, Each(b, item, in))}
	})
	c := newCluster(t, []Definition{w},
		Provide("worker", Bind(item, func(_ Call, i int) (int, error) { return i, nil })),
		Provide("join", Bind(join, func(_ Call, items []int) (int, error) { return len(items), nil })))
	worker, receiver := c.nodes[0], c.nodes[1]
	run, err := Start(ctx, worker, w, Key{"t", "k"}, []int{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}

	var report message
	err = worker.update(ctx, worker.key(run.Tenant, run.ID), nil, func(s *runState, tx store.Transaction) error {
		sent := s.MessageSequence
		tasks, err := worker.claimTasks(s, tx.Now().UnixMilli(), 3)

		if err != nil || len(tasks) != 3 {
			t.Fatalf("claimed %d: %v", len(tasks), err)
		}

		if s.MessageSequence != sent {
			t.Fatal("reported intermediate child state")
		}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	row, err := worker.cfg.Store.Get(ctx, worker.key(run.Tenant, run.ID))
	if err != nil {
		t.Fatal(err)
	}

	s, err := worker.decodeState(row)
	if err != nil {
		t.Fatal(err)
	}

	count := 0

	for _, out := range s.Outbox {
		m := out.Message

		if m.Kind == "report" && len(m.Outcome.Children) > 0 && m.Outcome.Children[0].Phase == executing {
			count++
			report = m
		}
	}

	if count != 1 {
		t.Fatalf("expected one collection report, got %d", count)
	}

	body, err := worker.pack(report)
	if err != nil {
		t.Fatal(err)
	}

	for range 2 {
		if err := receiver.Receive(ctx, body); err != nil {
			t.Fatal(err)
		}
	}

	row, err = receiver.cfg.Store.Get(ctx, receiver.key(run.Tenant, run.ID))

	if err != nil || row.Revision != 1 {
		t.Fatalf("duplicate rewrote journal: revision=%d err=%v", row.Revision, err)
	}

	acks, err := c.bus.Drain(ctx, worker.Service(), worker.Receive, 10)

	if err != nil || acks != 2 {
		t.Fatalf("acks=%d err=%v", acks, err)
	}

	row, err = worker.cfg.Store.Get(ctx, worker.key(run.Tenant, run.ID))

	if err != nil || row.Revision != 3 {
		t.Fatalf("duplicate ack rewrote journal: revision=%d err=%v", row.Revision, err)
	}
}

func TestSiblingClaimsCommitWithResultsAndRecoverAfterRestart(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		name := "commit"

		if rollback {
			name = "rollback"
		}

		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			var calls atomic.Int32

			c, w := batchWorker(t, func(_ Call, i int) (int, error) { calls.Add(1); return i, nil })
			n := c.nodes[0]
			run, err := Start(ctx, n, w, Key{"t", "refill"}, []int{1, 2, 3, 4, 5})
			if err != nil {
				t.Fatal(err)
			}

			key := n.key(run.Tenant, run.ID)
			var first []attempt
			err = n.update(ctx, key, nil, func(s *runState, tx store.Transaction) error {
				var err error
				first, err = n.claimTasks(s, tx.Now().UnixMilli(), 2)

				return err
			})

			if err != nil || len(first) != 2 {
				t.Fatalf("claim: %v", err)
			}

			journal := n.cfg.Store
			abort := errors.New("commit failed")

			if rollback {
				n.cfg.Store = rollbackStore{journal, abort}
			}

			results := []*taskResult{n.execute(ctx, key, first[0]), n.execute(ctx, key, first[1])}
			next, err := n.complete(ctx, key, results, true)
			n.cfg.Store = journal
			if rollback {
				if !errors.Is(err, abort) || len(next) != 0 {
					t.Fatalf("uncommitted claims escaped: %d, %v", len(next), err)
				}
			} else if err != nil || len(next) != 2 {
				t.Fatalf("missing claims: %d, %v", len(next), err)
			}
			view, err := n.Inspect(ctx, run.Tenant, run.ID)
			if err != nil {
				t.Fatal(err)
			}

			parent := w.Definition().Result
			firstState, thirdState := success, executing
			wantCalls := int32(5)

			if rollback {
				firstState, thirdState = executing, ready
				wantCalls = 7
			}

			if view.Steps[itemID(parent, 0)].State != string(firstState) ||
				view.Steps[itemID(parent, 2)].State != string(thirdState) {
				t.Fatalf("inconsistent commit: %v", view.Steps)
			}

			// Simulate losing the process before the next handlers started.
			c.clock.Advance(2 * time.Second)
			c.pump(t, 5)
			snap, err := run.Snapshot(ctx)

			if err != nil || snap.State != Succeeded || string(snap.Result) != "[1,2,3,4,5]" ||
				calls.Load() != wantCalls {
				t.Fatalf("calls=%d snapshot=%+v err=%v", calls.Load(), snap, err)
			}
		})
	}
}
