package relay

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/stremovskyy/relay/store"
)

type attempt struct {
	task              *taskState
	binding           *Binding
	run               string
	workflow, version string
	trace             map[string]string
	timeout           time.Duration
}

func (n *Node) claimTasks(s *runState, now int64, limit int) ([]attempt, error) {
	return n.claimFrom(s, now, limit, sortedTasks(s))
}

func (n *Node) claimFrom(s *runState, now int64, limit int, ids []string) ([]attempt, error) {
	var tasks []attempt

	for _, id := range ids {
		if len(tasks) >= limit {
			break
		}

		t := s.Tasks[id]

		if s.delegated(t) {
			continue
		}

		eligible := (t.Phase == ready || t.Phase == retrying) && t.NextAt <= now

		if t.Phase == executing && t.LeaseUntil <= now {
			eligible = true
		}

		if !eligible {
			continue
		}

		op, ok := s.operation(t.Node)

		if !ok {
			return nil, errors.New("relay: task operation not in plan")
		}

		var parkCode string

		switch {
		case waitingForEvent(t) && signalDeadline(t) <= now:
			parkCode = signalExpired
		case t.Attempt-t.RetryBase >= n.cfg.retryPolicy(op.Retry).MaxAttempts:
			parkCode = "retry_budget_exhausted"
		}

		if parkCode != "" {
			n.parkTask(s, t, parkCode, now)
			continue
		}

		binding := n.bindings[op.Key()]

		if binding == nil || !binding.spec.matches(op) {
			n.parkTask(s, t, "handler_version_missing", now)
			continue
		}

		if s.Control != nil && t.ID == s.Manifest.Result && !t.Undo {
			c := s.Control
			if c.Decision == "" {
				c.Decision = "committing"
			} else if c.Decision != "committing" {
				continue
			}
		}

		t.Token++
		t.LeaseUntil = now + n.cfg.Lease.Milliseconds()
		t.startAttempt()
		n.progress(s, t, now)

		if tasks == nil {
			capacity := min(limit, len(ids))

			if t.Parent != "" && binding.spec.ReadOnly && !binding.spec.Atomic && limit < eachWindow {
				capacity = min(reservationWaves*limit, eachWindow, len(ids))
			}

			tasks = make([]attempt, 0, capacity)
		}

		// Only the attempt owns the assembled input. Atomic handlers load
		// it in the transaction that checks the fence and commits the result.
		if !binding.spec.Atomic {
			if group := s.pageSource(t); group != nil {
				input, err := n.eachResult(s, group)
				if err != nil {
					return nil, err
				}

				local := *t
				local.Input = input
				t = &local
			}
		}

		tasks = append(
			tasks,
			attempt{t, binding, s.ID, s.Snapshot.Workflow, s.Snapshot.Version, s.Trace, op.AttemptTimeout},
		)
	}

	return tasks, nil
}

// Commit lease tokens and retry deadlines before running handlers or publishing.
func (n *Node) process(ctx context.Context, key store.Key, slots int, released chan<- int) error {
	return n.processClaim(ctx, key, slots, released, nil)
}

func (n *Node) processClaim(ctx context.Context, key store.Key, slots int, released chan<- int, w *worker) error {
	var tasks []attempt
	var messages []message
	claimStart := time.Now()
	claim := n.cfg.Store.Update

	if journal, ok := n.cfg.Store.(store.DueUpdater); ok {
		claim = journal.UpdateDue
	}

	err := n.transact(ctx, key, nil, func(s *runState, tx store.Transaction) error {
		now := tx.Now().UnixMilli()

		if tx.Record().WakeAt > now || (s.Manifest != nil && n.definition(s.Manifest.Hash) == nil) {
			return errUnchanged
		}

		messages = n.claimMessages(s, now)

		if slots == 0 {
			if len(messages) == 0 {
				return errUnchanged
			}

			return nil
		}

		limit := slots

		if len(messages) > 0 && limit > 1 {
			limit--
		}

		if n.cfg.TenantConcurrency > 0 {
			// Never hold an outbox delivery behind a busy tenant. Limit the
			// speculative claim to the one handler covered by admission.
			if len(messages) > 0 {
				return nil
			}

			limit = 1
		}

		var err error
		tasks, err = n.claimTasks(s, now, limit)

		if err == nil && len(tasks) > 0 && n.cfg.TenantConcurrency > 0 {
			if err = n.acquireSlot(ctx, tx, tasks[0].task); errors.Is(err, errTenantBusy) {
				tasks = nil

				return errUnchanged
			}

			return err
		}

		if err == nil && released != nil && len(messages) == 0 {
			tasks = reserveItems(s, now, limit, tasks)
		}

		return err
	}, nil, claim)

	if w != nil && !w.ready.finish(key) {
		n.notify()
	}

	// Tick runs a single pass inline. Serve returns unused capacity promptly
	// and gives back each occupied slot only after its work has settled.
	release := func(count int) {
		if released != nil && count > 0 {
			released <- count
		}
	}

	if err != nil {
		release(slots)

		return err
	}

	if len(tasks) == 0 {
		release(slots - 1)
		defer release(1)

		return n.publish(ctx, messages)
	}

	// A slow broker must not delay starting a leased handler. Reserve one
	// slot for publishing when possible, otherwise share the sole slot.
	var published chan error

	if len(messages) > 0 && released != nil {
		separate := slots > 1

		if separate {
			slots--
		}

		published = make(chan error, 1)
		go func() {
			err := n.publish(ctx, messages)

			if separate {
				release(1)
			}

			published <- err
		}()
	}

	slotsUsed := min(slots, len(tasks))
	release(slots - slotsUsed)
	if len(tasks) == 1 && (released == nil || !n.canRefillOne(tasks[0])) {
		defer release(1)

		r := n.execute(ctx, key, tasks[0])
		_, err = n.complete(ctx, key, []*taskResult{r}, false)
	} else {
		err = n.runTasks(ctx, key, tasks, slotsUsed, released, claimStart)
	}

	if published != nil {
		return errors.Join(err, <-published)
	}

	return errors.Join(err, n.publish(ctx, messages))
}

type taskResult struct {
	task   *taskState
	output json.RawMessage
	err    error

	end func(error)
}

func (t *taskState) startAttempt() {
	t.Started = true
	t.Phase = executing
	t.Attempt++
	t.Revision++
	t.NextAt = 0
	t.Problem = nil
}

const reservationWaves = 4

// A reservation fences a fresh read-only child but keeps it ready, with
// its next claim deferred until lease expiry. A crash or a slow sibling
// cannot charge the retry budget of work that has not been dispatched.
func reserveItems(s *runState, now int64, slots int, tasks []attempt) []attempt {
	return reserveSiblings(s, now, slots, tasks, false)
}

func reserveSiblings(s *runState, now int64, slots int, tasks []attempt, refill bool) []attempt {
	if slots < 1 || slots >= eachWindow || len(tasks) != slots || s.Stopping ||
		(s.Control != nil && len(s.Outbox) != 0) {
		return tasks
	}

	first := tasks[0]
	parent := first.task.Parent

	if parent == "" || !first.binding.spec.ReadOnly || first.binding.spec.Atomic {
		return tasks
	}

	collection := s.Tasks[parent]
	children := collection.Children

	// Keep small batches available to peers. On a split window, only
	// reserve siblings in this part, never work owned by another part.
	if len(children) <= slots {
		return tasks
	}

	start := 0
	limit := reservationWaves * slots

	if s.Control == nil {
		if collection.SplitTotal != 0 {
			// Leave at least eight independently claimable groups across a full window.
			limit = max(slots, min(collection.SplitTotal, eachWindow)/8)

			if refill {
				// After the first wave, peers have had a chance to claim their own blocks.
				limit = reservationWaves * slots
			}

			for start < len(children) && children[start] != first.task.ID {
				start++
			}
		} else if len(children) < eachWindow {
			return tasks
		}
	}

	if start+slots >= len(children) || limit <= slots {
		return tasks
	}

	for i, a := range tasks {
		if a.task.ID != children[start+i] || a.task.Attempt != 1 {
			return tasks
		}
	}

	for _, id := range children[start+slots : min(len(children), start+limit)] {
		t := s.Tasks[id]

		if t.Phase != ready || t.Token != 0 || t.NextAt > now {
			break
		}

		t.Token++
		t.LeaseUntil = first.task.LeaseUntil
		t.NextAt = t.LeaseUntil
		a := first
		a.task = t
		tasks = append(tasks, a)
	}

	return tasks
}

// A provider can claim a fresh sibling as its previous result commits.
// Tenant slots need a separate admission and atomic handlers commit themselves.
func (n *Node) canRefillOne(a attempt) bool {
	return n.cfg.TenantConcurrency == 0 && a.task.Parent != "" && a.binding.spec.ReadOnly && !a.binding.spec.Atomic
}

func (n *Node) runTasks(
	ctx context.Context,
	key store.Key,
	tasks []attempt,
	slots int,
	released chan<- int,
	claimStart time.Time,
) error {
	// Return to the scheduler after at most four consecutive commits.
	const maxGroups = 4
	var errs []error
	done := make(chan *taskResult, slots)
	launch := func(a attempt) { go func() { done <- n.execute(ctx, key, a) }() }

	for round := 1; len(tasks) > 0; round++ {
		for _, a := range tasks[:slots] {
			launch(a)
		}

		queued := tasks[slots:]
		active := slots
		var next []attempt

		for active > 0 {
			// Never extend a speculative dispatch past the heartbeat boundary.
			budget := time.Until(claimStart.Add(n.cfg.Lease / 3))
			group, unused, running := collectResults(ctx, done, active, queued, launch, budget)
			refill := round < maxGroups && len(group)+len(unused) == len(tasks) &&
				(slots > 1 || n.canRefillOne(tasks[0]))
			claimStart = time.Now()
			var err error
			next, err = n.commitGroup(ctx, key, group, refill, slots, unused)
			if err != nil {
				errs = append(errs, err)
			}

			// Completed attempts release capacity only after their commit.
			// The first partial commit has returned all unused reservations.
			queued = nil
			active = running
			keep := active + min(slots, len(next))

			if free := slots - keep; free > 0 {
				released <- free
			}

			slots = keep
		}

		tasks = next
	}

	return errors.Join(errs...)
}

// Fill a free slot from the same committed reservation while handlers are
// finishing quickly. On a stall or an error, flush completed results and
// give undispatched items back to the scheduler in the same transaction.
func collectResults(
	ctx context.Context,
	done <-chan *taskResult,
	active int,
	queued []attempt,
	launch func(attempt),
	budget time.Duration,
) ([]*taskResult, []attempt, int) {
	group := make([]*taskResult, 0, active+len(queued))

	// A slow first wave can still commit and claim the next wave together.
	// Wait for its first result before starting the short coalescing timer.
	// If all slots stall, let another worker take the untouched siblings.
	deadline := time.Now().Add(budget)
	var first *taskResult
	if len(queued) == 0 {
		first = <-done
	} else {
		timer := time.NewTimer(min(100*time.Millisecond, budget))

		select {
		case first = <-done:
			timer.Stop()
		case <-timer.C:
			return nil, queued, active
		}
	}

	// Loading the first item may take longer than processing its siblings.
	// Bound further speculative dispatch by both wall time and the lease.
	until := time.Now().Add(2 * time.Millisecond)

	if deadline.Before(until) {
		until = deadline
	}

	dispatch := len(queued) != 0 && time.Now().Before(until)

	if !dispatch {
		until = time.Now().Add(250 * time.Microsecond)
	}

	timer := time.NewTimer(time.Until(until))
	defer timer.Stop()

	for result := first; ; {
		group = append(group, result)
		active--

		if dispatch && len(queued) > 0 {
			if result == nil || result.err != nil || ctx.Err() != nil || !time.Now().Before(until) {
				return group, queued, active
			}

			launch(queued[0])
			queued = queued[1:]
			active++
		}

		if active == 0 {
			return group, queued, 0
		}

		select {
		case result = <-done:
		case <-timer.C:
			// A scheduler pause can make the timer and queued results
			// ready together. Drain what is already available.
			for len(done) > 0 {
				group = append(group, <-done)
				active--
			}

			return group, queued, active
		}
	}
}
