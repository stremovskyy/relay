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
	op := NewOperation[int, int]("worker", "item").ReadOnly()
	w := MustDefine("batch", "v1", func(b *Builder, in Ref[[]int]) Plan[[]int] {
		return Plan[[]int]{Result: Each(b, op, in)}
	})

	workerService := NewService("worker")
	op.On(workerService).Bind(handler)

	return newCluster(t, []Definition{w}, workerService), w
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
	var first atomic.Bool
	var active, peak atomic.Int32
	c, w := batchWorker(t, func(call Call, i int) (int, error) {
		count := active.Add(1)
		defer active.Add(-1)

		for p := peak.Load(); count > p && !peak.CompareAndSwap(p, count); p = peak.Load() {
		}

		// Goroutines can start out of input order. Hold the first actual
		// handler so a second slot must drain all other siblings.
		slow := first.CompareAndSwap(false, true)
		started <- i

		if slow {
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
	run, err := registered(t, n, w).ForTenant("t").WithKey("k").WithInput(input).Submit(ctx)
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
	run, err := registered(t, n, w).ForTenant("t").WithKey("k").WithInput([]int{1, 2, 3}).Submit(ctx)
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
	r, err := registered(t, n, w).ForTenant("t").WithKey("k").WithInput([]int{2, 1}).Submit(ctx)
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
	key := "k"
	request := registered(t, n, w).ForTenant("t").WithKey(key).WithInput([]int{3})
	run, err := request.Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 1)

	if _, err = request.Submit(ctx); err != nil {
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
	op := NewOperation[int, int]("worker", "update")
	w := MustDefine("cancel-batch", "v1", func(b *Builder, in Ref[[]int]) Plan[[]int] {
		return Plan[[]int]{Result: Each(b, op, in)}
	})
	workerService := NewService("worker")
	op.On(workerService).Bind(func(call Call, i int) (int, error) {
		started <- struct{}{}

		select {
		case <-resume:
			return Effect(call, "update", adapter, i)
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	})
	c := newCluster(t, []Definition{w}, workerService)
	n := c.nodes[0]
	r, err := registered(t, n, w).ForTenant("t").WithKey("cancel").WithInput([]int{1, 2, 3, 4}).Submit(ctx)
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
	item := NewOperation[int, int]("worker", "item").ReadOnly()
	join := NewOperation[[]int, int]("join", "count").ReadOnly()
	w := MustDefine("remote", "v1", func(b *Builder, in Ref[[]int]) Plan[int] {
		return Plan[int]{Result: CallTask(b, join, Each(b, item, in))}
	})
	workerService := NewService("worker")
	item.On(workerService).Bind(func(_ Call, i int) (int, error) { return i, nil })
	joinService := NewService("join")
	join.On(joinService).Bind(func(_ Call, items []int) (int, error) { return len(items), nil })
	c := newCluster(t, nil, workerService, joinService)
	worker, receiver := c.nodes[0], c.nodes[1]
	run, err := registered(t, receiver, w).ForTenant("t").WithKey("k").WithInput([]int{1, 2, 3}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if err := receiver.Tick(ctx); err != nil {
		t.Fatal(err)
	}

	if count, err := c.bus.Drain(ctx, worker.Service(), worker.Receive, 1); err != nil || count != 1 {
		t.Fatal(count, err)
	}

	if count, err := c.bus.Drain(ctx, receiver.Service(), receiver.Receive, 1); err != nil || count != 1 {
		t.Fatal(count, err)
	}

	before, err := receiver.cfg.Store.Get(ctx, receiver.key(run.Tenant, run.ID))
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

	if err != nil || row.Revision != before.Revision+1 {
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
			run, err := registered(t, n, w).ForTenant("t").WithKey("refill").WithInput([]int{1, 2, 3, 4, 5}).Submit(ctx)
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

func claimWindow(t *testing.T, n *Node, key store.Key, slots int) []attempt {
	t.Helper()
	var tasks []attempt
	err := n.update(context.Background(), key, nil, func(s *runState, tx store.Transaction) error {
		now := tx.Now().UnixMilli()
		var err error
		tasks, err = n.claimTasks(s, now, slots)
		if err != nil {
			return err
		}

		tasks = reserveItems(s, now, slots, tasks)

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	return tasks
}

func TestReadOnlyWindowSealAndNextClaimAreAtomic(t *testing.T) {
	ctx := context.Background()
	c, w := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]
	input := numberedItems(2 * eachWindow)
	r, err := registered(t, n, w).ForTenant("t").WithKey("seal").WithInput(input).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	key := n.key(r.Tenant, r.ID)
	tasks := claimWindow(t, n, key, 8)
	finish := func(tasks []attempt) ([]attempt, error) {
		if len(tasks) != eachWindow {
			t.Fatalf("claimed %d items", len(tasks))
		}

		results := make([]*taskResult, 0, len(tasks))

		for _, a := range tasks {
			results = append(results, n.execute(ctx, key, a))
		}

		return n.commitGroup(ctx, key, results, true, 8, nil)
	}

	// Simulate a failed write after both sealing and selecting the next window.
	journal := n.cfg.Store
	abort := errors.New("abort")
	n.cfg.Store = rollbackStore{journal, abort}
	next, err := finish(tasks)
	n.cfg.Store = journal

	if !errors.Is(err, abort) || len(next) != 0 {
		t.Fatal("claims escaped rollback", len(next), err)
	}

	row, err := journal.Get(ctx, key)

	if err != nil || row.Revision != 2 || row.PageCount != 2 {
		t.Fatal(row.Revision, row.PageCount, err)
	}

	c.clock.Advance(2 * time.Second)
	c.pump(t, len(input))
	view, err := r.Snapshot(ctx)

	if err != nil || view.State != Succeeded || view.Steps[itemID(w.Definition().Result, 0)].Attempt != 2 ||
		view.Steps[itemID(w.Definition().Result, eachWindow-1)].Attempt != 1 {
		t.Fatal(view.State, err)
	}

	// Two fresh windows require Submit, one claim and two result commits.
	r, err = registered(t, n, w).ForTenant("t").WithKey("success").WithInput(input).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	key = n.key(r.Tenant, r.ID)
	next, err = finish(claimWindow(t, n, key, 8))

	if err != nil || len(next) != eachWindow || next[0].task.ID != itemID(w.Definition().Result, eachWindow) {
		t.Fatal("wrong refill", len(next), err)
	}

	if next, err = finish(next); err != nil || len(next) != 0 {
		t.Fatal(len(next), err)
	}

	row, err = journal.Get(ctx, key)

	if err != nil || row.Revision != 4 || row.PageCount != 4 || row.WakeAt != store.Idle {
		t.Fatal(row.Revision, row.PageCount, err)
	}

	got, err := r.Wait(ctx)

	if err != nil || !slices.Equal(got, input) {
		t.Fatal(got, err)
	}
}

func TestReservationExpiryPreservesBudgetAndFencesOldResult(t *testing.T) {
	ctx := context.Background()
	c, w := batchWorker(t, func(call Call, i int) (int, error) {
		if call.Attempt() != 1 {
			t.Errorf("item %d attempt %d", i, call.Attempt())
		}

		return i, nil
	})
	n := c.nodes[0]
	n.cfg.MaxAttempts = 1
	r, err := registered(t, n, w).ForTenant("t").WithKey("expiry").WithInput([]int{1, 2, 3, 4}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	key := n.key(r.Tenant, r.ID)
	tasks := claimWindow(t, n, key, 2)

	if len(tasks) != 4 {
		t.Fatal(len(tasks))
	}

	first := []*taskResult{n.execute(ctx, key, tasks[0]), n.execute(ctx, key, tasks[1])}

	if _, err = n.complete(ctx, key, first, false); err != nil {
		t.Fatal(err)
	}

	if other := claimWindow(t, n, key, 2); len(other) != 0 {
		t.Fatal("concurrent claim", len(other))
	}

	c.clock.Advance(2 * time.Second)
	newer := claimWindow(t, n, key, 2)

	if len(newer) != 2 || newer[0].task.Token <= tasks[2].task.Token {
		t.Fatal("reservation not reclaimed")
	}

	late := &taskResult{task: tasks[2].task, output: []byte("999"), end: func(err error) {
		if !errors.Is(err, ErrFenced) {
			t.Fatal("stale completion", err)
		}
	}}

	if _, err = n.complete(ctx, key, []*taskResult{late}, false); err != nil {
		t.Fatal(err)
	}

	if _, err = n.complete(ctx, key, []*taskResult{n.execute(ctx, key, newer[0]), n.execute(ctx, key, newer[1])}, false); err != nil {
		t.Fatal(err)
	}

	s, err := r.Snapshot(ctx)

	if err != nil || s.State != Succeeded || string(s.Result) != "[1,2,3,4]" {
		t.Fatal(s, err)
	}
}

func TestSlowWaveReclaimsUnusedItemsInResultCommit(t *testing.T) {
	ctx := context.Background()
	c, w := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]
	r, err := registered(t, n, w).ForTenant("t").WithKey("wave").WithInput(numberedItems(4)).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	key := n.key(r.Tenant, r.ID)
	tasks := claimWindow(t, n, key, 2)

	if len(tasks) != 4 {
		t.Fatal(len(tasks))
	}

	group := []*taskResult{n.execute(ctx, key, tasks[0]), n.execute(ctx, key, tasks[1])}
	next, err := n.commitGroup(ctx, key, group, true, 2, tasks[2:])

	if err != nil || len(next) != 2 {
		t.Fatal(len(next), err)
	}

	for i, a := range next {
		old := tasks[i+2].task

		if a.task.ID != old.ID || a.task.Token <= old.Token || a.task.Attempt != 1 {
			t.Fatal(a.task.ID, a.task.Token, a.task.Attempt)
		}
	}

	if _, err = n.complete(ctx, key, []*taskResult{n.execute(ctx, key, next[0]), n.execute(ctx, key, next[1])}, false); err != nil {
		t.Fatal(err)
	}

	row, err := n.cfg.Store.Get(ctx, key)

	if err != nil || row.Revision != 4 || row.WakeAt != store.Idle {
		t.Fatal(row.Revision, row.WakeAt, err)
	}
}

func TestReservationTimeoutReturnsUnstartedSiblings(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	block := make(chan struct{})
	var calls atomic.Int32
	c, w := batchWorker(t, func(call Call, i int) (int, error) {
		calls.Add(1)

		if i < 2 {
			select {
			case <-block:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}

		if call.Attempt() != 1 {
			t.Errorf("unexpected attempt %d", call.Attempt())
		}

		return i, nil
	})
	n := c.nodes[0]
	n.cfg.MaxAttempts = 1
	input := numberedItems(8)
	r, err := registered(t, n, w).ForTenant("t").WithKey("slow").WithInput(input).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	key := n.key(r.Tenant, r.ID)
	released := make(chan int, 2)
	done := make(chan error, 1)
	go func() { done <- n.process(ctx, key, 2, released) }()

	for {
		row, err := n.cfg.Store.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}

		if row.Revision >= 3 {
			break
		}

		time.Sleep(time.Millisecond)
	}

	// Another worker can process all the returned reservations immediately.
	c.pump(t, 6)
	s, err := r.Snapshot(ctx)

	if err != nil || s.Steps[itemID(w.Definition().Result, 7)].State != string(success) {
		t.Fatal(s, err)
	}

	close(block)

	select {
	case err = <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	got, err := r.Wait(ctx)

	if err != nil || !slices.Equal(got, input) || calls.Load() != 8 {
		t.Fatal(got, calls.Load(), err)
	}
}

func TestStopFencesReservedItems(t *testing.T) {
	ctx := context.Background()
	c, w := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]
	r, err := registered(t, n, w).ForTenant("t").WithKey("stop-reserved").WithInput(numberedItems(6)).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	key := n.key(r.Tenant, r.ID)
	tasks := claimWindow(t, n, key, 2)

	if len(tasks) != 6 {
		t.Fatal(len(tasks))
	}

	if err = r.Cancel(ctx); err != nil {
		t.Fatal(err)
	}

	if _, err = n.commitGroup(ctx, key, []*taskResult{n.execute(ctx, key, tasks[0]), n.execute(ctx, key, tasks[1])}, false, 2, tasks[2:]); err != nil {
		t.Fatal(err)
	}

	s, err := r.Snapshot(ctx)

	if err != nil || s.State != Cancelled {
		t.Fatal(s, err)
	}

	for _, a := range tasks[2:] {
		st := s.Steps[a.task.ID]

		if st.State != string(skipped) || st.Attempt != 0 {
			t.Fatal(st)
		}
	}
}

func TestReservedAwaitPersistsBeforeCompletion(t *testing.T) {
	ctx := context.Background()
	c, w := batchWorker(t, func(call Call, i int) (int, error) {
		if i == 3 {
			return Await[int](call, "done", time.Minute)
		}

		return i, nil
	})
	n := c.nodes[0]
	r, err := registered(t, n, w).ForTenant("t").WithKey("await").WithInput([]int{1, 2, 3}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	key := n.key(r.Tenant, r.ID)
	tasks := claimWindow(t, n, key, 2)

	if len(tasks) != 3 {
		t.Fatal(len(tasks))
	}

	waiting := n.execute(ctx, key, tasks[2])

	if err = r.Cancel(ctx); err != nil {
		t.Fatal(err)
	}

	if _, err = n.complete(ctx, key, []*taskResult{n.execute(ctx, key, tasks[0]), n.execute(ctx, key, tasks[1]), waiting}, false); err != nil {
		t.Fatal(err)
	}

	step := tasks[2].task.ID
	s, err := r.Snapshot(ctx)

	if err != nil || s.State.Terminal() || s.Steps[step].Attempt != 1 || s.Steps[step].State != string(retrying) {
		t.Fatal(s, err)
	}

	if err = n.Signal(ctx, r.Tenant, r.ID, step, "done", "callback", 3); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 2)

	if s, err = r.Snapshot(ctx); err != nil || s.State != Cancelled || s.Steps[step].Attempt != 2 {
		t.Fatal(s, err)
	}
}

func TestReservedHeartbeatRenewsThroughResultCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	release := make(chan struct{})
	c, w := batchWorker(t, func(call Call, i int) (int, error) {
		if i == 2 {
			select {
			case <-release:
			case <-call.Context().Done():
				return 0, call.Context().Err()
			}
		}

		return i, nil
	})
	n := c.nodes[0]
	n.cfg.Lease = 60 * time.Millisecond
	n.cfg.AttemptTimeout = 5 * time.Second
	run, err := registered(t, n, w).ForTenant("tenant").WithKey("heartbeat").WithInput([]int{1, 2}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	key := n.key(run.Tenant, run.ID)
	tasks := claimWindow(t, n, key, 1)

	if len(tasks) != 2 {
		t.Fatal(len(tasks))
	}

	// The first handler has returned. The reserved sibling is still running.
	first := n.execute(ctx, key, tasks[0])
	second := make(chan *taskResult, 1)
	go func() { second <- n.execute(ctx, key, tasks[1]) }()

	for range 2 {
		c.clock.Advance(40 * time.Millisecond)
		want := c.clock.Now().Add(n.cfg.Lease).UnixMilli()

		for {
			row, err := n.cfg.Store.Get(ctx, key)
			if err != nil {
				t.Fatal(err)
			}

			state, err := n.decodeState(row)
			if err != nil {
				t.Fatal(err)
			}

			a, b := state.Tasks[first.task.ID], state.Tasks[itemID(w.Definition().Result, 1)]

			if a.LeaseUntil == want && b.LeaseUntil == want && b.Phase == executing && b.Attempt == 1 {
				break
			}

			time.Sleep(time.Millisecond)
		}
	}

	close(release)

	if _, err = n.complete(ctx, key, []*taskResult{first, <-second}, false); err != nil {
		t.Fatal(err)
	}

	got, err := run.Wait(ctx)

	if err != nil || !slices.Equal(got, []int{1, 2}) {
		t.Fatal(got, err)
	}
}
