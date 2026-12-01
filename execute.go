package relay

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/stremovskyy/relay/store"
)

func (n *Node) valueLimit() int {
	limit := n.cfg.MaxMessageBytes / 8

	if limit > 256<<10 {
		limit = 256 << 10
	}

	return limit
}

func (n *Node) checkResultSize(s *runState, t *taskState, out json.RawMessage) error {
	if len(out) > n.valueLimit() {
		return Attention("value_limit")
	}

	if t.Parent == "" {
		return nil
	}

	// Check under the same lock as the child commit. Reserve a quarter of
	// the envelope for identifiers, progress, reversible inputs and signing.
	group := s.Tasks[t.Parent]
	count := len(group.Children)

	if group.Pages != nil {
		count = group.Pages.Progress.Total
	}

	size := len(out) + count + 1 + group.ResultBytes // JSON array and separators

	if size > n.cfg.MaxMessageBytes-n.cfg.MaxMessageBytes/4 {
		return Attention("fanout_result_limit")
	}

	return nil
}

func (n *Node) execute(parent context.Context, key store.Key, a attempt) *taskResult {
	t, binding := a.task, a.binding

	// The journal has committed the reservation. Only this worker owns
	// the decoded task now, so it can prepare the attempt in place.
	if t.Phase == ready {
		t.startAttempt()
	}

	c, finish := n.beginCall(parent, key, a)

	if binding.spec.Atomic && !t.Undo {
		err := n.executeAtomic(c, binding)
		if err == nil {
			finish(nil)

			return nil
		}

		c.scope.closed.Store(true)

		return &taskResult{task: t, err: c.workerError(err), end: finish}
	}

	result, err := safeInvoke(binding, c, t.Input, t.Undo)

	return &taskResult{task: t, output: result, err: c.closeHandler(err), end: finish}
}

var errAttemptTimeout = errors.New("relay: attempt timed out")

// Claims and speculative dispatch use parent directly. Only work already
// claimed gets a grace period, including its lease heartbeat.
func attemptContext(parent context.Context, timeout, grace time.Duration) (context.Context, context.CancelFunc) {
	if grace == 0 {
		return context.WithTimeoutCause(parent, timeout, errAttemptTimeout)
	}

	ctx, cancel := context.WithTimeoutCause(context.WithoutCancel(parent), timeout, errAttemptTimeout)
	stop := context.AfterFunc(parent, func() {
		timer := time.NewTimer(grace)
		defer timer.Stop()

		select {
		case <-ctx.Done():
		case <-timer.C:
			cancel()
		}
	})

	return ctx, func() { stop(); cancel() }
}

func (n *Node) beginCall(parent context.Context, key store.Key, a attempt) (Call, func(error)) {
	t := a.task
	setDefault(&a.timeout, n.cfg.AttemptTimeout)
	ctx, cancel := attemptContext(parent, a.timeout, n.cfg.DrainTimeout)

	if a.run == "" {
		a.run = key.Run
	}

	info := AttemptInfo{
		Namespace:    n.cfg.Namespace,
		Service:      n.cfg.Service,
		Run:          a.run,
		Tenant:       key.Tenant,
		Step:         t.ID,
		Attempt:      t.Attempt,
		Compensation: t.Undo,
		Workflow:     a.workflow,
		Version:      a.version,
	}

	if n.cfg.Propagation != nil {
		ctx = n.cfg.Propagation.Extract(ctx, traceHeaders(a.trace))
	}

	end := func(error) {}

	if n.cfg.Observer != nil {
		ctx, end = n.cfg.Observer.Attempt(ctx, info)
		if end == nil {
			end = func(error) {}
		}
	}

	scope := &callScope{node: n, key: key, task: t.ID, token: t.Token, ctx: ctx, worker: parent, info: info}
	scope.active.Store(true)
	c := Call{scope}
	heartbeatStop := make(chan struct{})
	heartbeatDone := make(chan struct{})
	// Most handlers finish before their first renewal. Only start a
	// heartbeat goroutine when the first lease interval actually elapses.
	interval := n.cfg.Lease / 3
	heartbeat := time.AfterFunc(interval, func() {
		defer close(heartbeatDone)

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for ctx.Err() == nil {
			if err := n.renewLease(c); err != nil {
				cancel()

				return
			}

			select {
			case <-heartbeatStop:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	})
	// A completed handler may wait behind a sibling's SQL transaction.
	// Keep renewing until the journal has accepted or fenced its result.
	finish := func(err error) {
		if !heartbeat.Stop() {
			close(heartbeatStop)
			<-heartbeatDone
		}

		scope.active.Store(false)
		end(err)
		cancel()
	}

	return c, finish
}

func (n *Node) renewLease(c Call) error {
	beatCtx, beatCancel := detached(c.Context())
	defer beatCancel()

	return n.update(beatCtx, c.scope.key, nil, func(s *runState, tx store.Transaction) error {
		current, err := checkTask(s, c, tx.Now().UnixMilli())
		if err != nil {
			return err
		}

		current.LeaseUntil = tx.Now().UnixMilli() + n.cfg.Lease.Milliseconds()

		return n.updateSlot(beatCtx, tx, current, current.LeaseUntil)
	})
}

func (n *Node) executeAtomic(c Call, binding *Binding) error {
	c.scope.atomicHandler = true

	return n.update(c.Context(), c.scope.key, nil, func(s *runState, tx store.Transaction) error {
		current, err := checkTask(s, c, tx.Now().UnixMilli())
		if err != nil {
			return err
		}

		if s.stopping(current) {
			return Reject("cancelled_before_effect")
		}

		if _, err := tx.SQL(); err != nil {
			return Attention("atomic_handler_requires_sql_store")
		}

		input := current.Input

		if group := s.pageSource(current); group != nil {
			input, err = n.eachResult(s, group)
			if err != nil {
				return err
			}
		}

		result, err := safeAtomic(binding, Transaction{Call: c, tx: tx}, input)
		err = c.closeHandler(err)
		if err != nil {
			return err
		}

		if err := n.checkResultSize(s, current, result); err != nil {
			return err
		}

		n.finish(s, current, success, result, nil, tx.Now().UnixMilli())

		return n.updateSlot(c.Context(), tx, current, 0)
	})
}

func (n *Node) complete(ctx context.Context, key store.Key, group []*taskResult, refill bool) ([]attempt, error) {
	return n.commitGroup(ctx, key, group, refill, len(group), nil)
}

func (n *Node) commitGroup(
	ctx context.Context,
	key store.Key,
	group []*taskResult,
	refill bool,
	slots int,
	unused []attempt,
) ([]attempt, error) {
	// Successful atomic handlers already committed their own result.
	results := group[:0]

	for _, r := range group {
		if r != nil {
			results = append(results, r)
		}
	}

	if len(results) == 0 && len(unused) == 0 {
		return nil, nil
	}

	var next []attempt
	parent := ""

	if len(results) > 0 {
		parent = results[0].task.Parent
	}

	refill = refill && parent != "" && len(results) == len(group)
	finishCtx, cancel := detached(ctx)
	defer cancel()

	err := n.updateAndPublish(finishCtx, key, nil, func(s *runState, tx store.Transaction) error {
		now := tx.Now().UnixMilli()
		changed := false

		for _, a := range unused {
			t := s.Tasks[a.task.ID]

			if !t.ownsLease(a.task.Token, now) || t.Phase != ready {
				continue
			}

			t.NextAt = now
			t.LeaseUntil = 0
			changed = true
		}

		for _, r := range results {
			current := s.Tasks[r.task.ID]

			// An atomic SQL commit may have succeeded despite a lost reply.
			if current != nil && current.Phase.terminal() {
				refill = false
				continue
			}

			if !current.ownsLease(r.task.Token, now) {
				r.err = ErrFenced
				refill = false
				continue
			}

			if current.Phase == ready {
				current.startAttempt()
			}

			if err := n.updateSlot(finishCtx, tx, current, 0); err != nil {
				return err
			}

			n.applyResult(s, current, r, now)
			refill = refill && current.Phase == success && current.Parent == parent
			changed = true
		}

		if !changed {
			return errUnchanged
		}

		// Refill only this collection. Providers stay within the window
		// admitted by the caller. A due delivery takes priority over a refill.
		if refill && !s.Stopping && ctx.Err() == nil && n.cfg.TenantConcurrency == 0 {
			collection := s.Tasks[parent]

			if s.Control == nil && (!collection.Operation.ReadOnly || collection.Operation.Atomic) {
				return nil
			}

			for _, out := range s.Outbox {
				if out.NextAt <= now {
					return nil
				}
			}

			// Seal a fully successful window before selecting the next
			// children. Never claim a new graph dependency here.
			if p := collection.Pages; s.Control != nil && p != nil && p.Failure == nil &&
				len(results) == len(collection.Children) &&
				p.Progress.Done+len(results) < p.Progress.Total {
				if _, err := n.advanceEach(s, collection, now); err != nil {
					return err
				}
			}

			var err error
			next, err = n.claimFrom(s, now, slots, collection.Children)
			s.refilled = len(next) > 0

			if err == nil && (len(results) > slots || collection.SplitTotal != 0 && len(unused) == 0) {
				next = reserveSiblings(s, now, slots, next, true)
			}

			return err
		}

		return nil
	})

	for _, r := range results {
		r.end(errors.Join(r.err, err))
	}

	if err != nil {
		// Never run handlers whose claim failed to commit.
		return nil, err
	}

	return next, nil
}

func (n *Node) applyResult(s *runState, current *taskState, r *taskResult, now int64) {
	if r.err == nil {
		if p := pendingEffect(current); p != nil {
			r.err = p
		}
	}

	if r.err == nil {
		r.err = pendingWait(current, now)
	}

	if r.err == nil {
		r.err = n.checkResultSize(s, current, r.output)
	}

	if r.err == nil {
		n.finish(s, current, success, r.output, nil, now)

		return
	}

	problem := failure(r.err, NeedsAttention)

	if problem.interrupted {
		if pending := pendingEffect(current); pending != nil {
			problem = pending
		} else {
			current.RetryBase++
			problem.Delay = time.Millisecond
		}
	}

	if problem.Kind == Rejected && hasUncertainEffect(current) {
		problem = &Failure{Kind: NeedsAttention, Code: "unresolved_effects_before_rejection"}
	}

	if problem.Kind == Rejected && hasSuccessfulEffect(current) {
		problem = &Failure{Kind: NeedsAttention, Code: "partial_step_effects"}
	}

	if problem.recheck {
		op, _ := s.operation(current.Node)

		if !op.ReadOnly || len(current.Effects) > 0 || pendingWait(current, now) != nil {
			problem = &Failure{Kind: NeedsAttention, Code: "invalid_recheck"}
		}
	}

	if !problem.recheck && (problem.Kind == Uncertain || problem.Kind == Pending) && !hasUncertainEffect(current) &&
		!trackedWait(current, problem) {
		problem = &Failure{Kind: NeedsAttention, Code: "untracked_external_outcome"}
	}

	current.Problem = problem
	current.LeaseUntil = 0
	current.Revision++

	switch problem.Kind {
	case Rejected:
		n.finish(s, current, rejected, nil, problem, now)

	case NeedsAttention:
		current.Phase = attention
		n.progress(s, current, now)

	default:
		current.Phase = retrying

		if !parkWait(current, r.task.Signals, now) {
			op, _ := s.operation(current.Node)
			n.scheduleRetry(current, op.Retry, now)

			if polling(current) && len(current.Signals) > len(r.task.Signals) {
				current.NextAt = now
			}
		}

		n.progress(s, current, now)
	}
}

func safeInvoke(b *Binding, c Call, input json.RawMessage, undo bool) (out json.RawMessage, err error) {
	defer func() {
		if recover() != nil {
			out = nil
			err = Attention("handler_panic")
		}
	}()

	if undo {
		if b.undo == nil {
			return nil, Attention("compensator_missing")
		}

		return b.undo(c, input)
	}

	if b.execute == nil {
		return nil, Attention("handler_missing")
	}

	return b.execute(c, input)
}

func safeAtomic(b *Binding, tx Transaction, input json.RawMessage) (out json.RawMessage, err error) {
	defer func() {
		if recover() != nil {
			out = nil
			err = Attention("atomic_handler_panic")
		}
	}()

	return b.atomic(tx, input)
}
