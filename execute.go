package relay

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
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
	size := len(out) + len(group.Children) + 1 // JSON array and separators

	for _, id := range group.Children {
		size += len(s.Tasks[id].Output)
	}

	if size > n.cfg.MaxMessageBytes-n.cfg.MaxMessageBytes/4 {
		return Attention("fanout_result_limit")
	}

	return nil
}

func (n *Node) backoff(attempt int, key string) time.Duration {
	d := n.cfg.RetryMin

	for i := 1; i < attempt && d < n.cfg.RetryMax; i++ {
		if d > n.cfg.RetryMax/2 {
			d = n.cfg.RetryMax
			break
		}

		d *= 2
	}

	if d > n.cfg.RetryMax {
		d = n.cfg.RetryMax
	}

	// Deterministic full-range jitter in [50%,100%], stable across restarts.
	h := sha256.Sum256([]byte(fmt.Sprintf("%s:%d", key, attempt)))
	fraction := binary.BigEndian.Uint64(h[:8]) % 500001
	delay := d/2 + time.Duration((int64(d)/1000000)*int64(fraction))

	if delay < time.Millisecond {
		delay = time.Millisecond
	}

	return delay
}

type attempt struct {
	task              *taskState
	spec              NodeSpec
	workflow, version string
	trace             map[string]string
}

func (n *Node) claimTasks(s *runState, now int64, limit int) ([]attempt, error) {
	var tasks []attempt

	for _, id := range sortedTasks(s) {
		if len(tasks) >= limit {
			break
		}

		t := s.Tasks[id]
		eligible := (t.Phase == ready || t.Phase == retrying) && t.NextAt <= now

		if t.Phase == executing && t.LeaseUntil <= now {
			eligible = true
		}

		if !eligible {
			continue
		}

		var parkCode string

		switch {
		case waitingForSignal(t) && signalDeadline(t) <= now:
			parkCode = signalExpired
		case t.Attempt-t.RetryBase >= n.cfg.MaxAttempts:
			parkCode = "retry_budget_exhausted"
		}

		if parkCode != "" {
			t.Phase = attention
			t.LeaseUntil = 0
			t.Problem = &Failure{Kind: NeedsAttention, Code: parkCode}
			t.Revision++
			n.progress(s, t, now)
			continue
		}

		spec, ok := s.Manifest.node(t.Node)

		if !ok {
			return nil, errors.New("relay: task operation not in plan")
		}

		if binding, ok := n.bindings[spec.Operation.Key()]; !ok || binding.spec != spec.Operation {
			t.Phase = attention
			t.Problem = &Failure{Kind: NeedsAttention, Code: "handler_version_missing"}
			t.Revision++
			n.progress(s, t, now)
			continue
		}

		if t.ID == s.Manifest.Result && !t.Undo {
			c := s.Control
			if c == nil {
				return nil, errors.New("relay: final task has no authority")
			}

			if c.Decision == "" {
				c.Decision = "committing"
			} else if c.Decision != "committing" {
				continue
			}
		}

		t.Started = true
		t.Phase = executing
		t.Attempt++
		t.Token++
		t.Revision++
		t.LeaseUntil = now + n.cfg.Lease.Milliseconds()
		t.Problem = nil
		n.progress(s, t, now)
		tasks = append(tasks, attempt{t, spec, s.Manifest.Name, s.Manifest.Version, s.Trace})
	}

	return tasks, nil
}

// Commit lease tokens and retry deadlines before running handlers or publishing.
func (n *Node) process(ctx context.Context, key store.Key, slots int, released chan<- int) error {
	var tasks []attempt
	var messages []message
	err := n.update(ctx, key, nil, func(s *runState, tx store.Transaction) error {
		now := tx.Now().UnixMilli()

		if tx.Record().WakeAt > now {
			return errUnchanged
		}

		messages = n.claimMessages(s, now)
		limit := slots

		if len(messages) > 0 && limit > 1 {
			limit--
		}

		var err error
		tasks, err = n.claimTasks(s, now, limit)

		return err
	})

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

	release(slots - len(tasks))
	if len(tasks) == 1 {
		defer release(1)

		r := n.execute(ctx, key, tasks[0])
		err = n.complete(ctx, key, []*taskResult{r})
	} else {
		err = n.runTasks(ctx, key, tasks, released)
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

func (n *Node) runTasks(ctx context.Context, key store.Key, tasks []attempt, released chan<- int) error {
	done := make(chan *taskResult, len(tasks))

	for _, a := range tasks {
		go func() { done <- n.execute(ctx, key, a) }()
	}

	// Coalesce results that finish together, but never wait for a slow
	// sibling before committing progress and releasing the other slots.
	var errs []error

	for remaining := len(tasks); remaining > 0; {
		group := []*taskResult{<-done}

		if remaining > 1 {
			timer := time.NewTimer(250 * time.Microsecond)
		collect:
			for len(group) < remaining {
				select {
				case result := <-done:
					group = append(group, result)
				case <-timer.C:
					break collect
				}
			}
			timer.Stop()
		}

		if err := n.complete(ctx, key, group); err != nil {
			errs = append(errs, err)
		}

		released <- len(group)
		remaining -= len(group)
	}

	return errors.Join(errs...)
}

func (n *Node) execute(parent context.Context, key store.Key, a attempt) *taskResult {
	t, spec := a.task, a.spec
	ctx, cancel := context.WithTimeout(parent, n.cfg.AttemptTimeout)
	info := AttemptInfo{
		Namespace:    n.cfg.Namespace,
		Service:      n.cfg.Service,
		Run:          key.Run,
		Tenant:       key.Tenant,
		Step:         t.ID,
		Attempt:      t.Attempt,
		Compensation: t.Undo,
	}
	info.Workflow, info.Version = a.workflow, a.version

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

	scope := &callScope{node: n, key: key, task: t.ID, token: t.Token, ctx: ctx, info: info}
	scope.active.Store(true)
	c := Call{scope}
	heartbeatStop := make(chan struct{})
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)

		ticker := time.NewTicker(n.cfg.Lease / 3)
		defer ticker.Stop()

		for {
			select {
			case <-heartbeatStop:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				beatCtx, beatCancel := detached(ctx)
				err := n.update(beatCtx, key, nil, func(s *runState, tx store.Transaction) error {
					current, err := checkTask(s, c, tx.Now().UnixMilli())
					if err != nil {
						return err
					}

					current.LeaseUntil = tx.Now().UnixMilli() + n.cfg.Lease.Milliseconds()

					return nil
				})
				beatCancel()

				if err != nil {
					cancel()

					return
				}
			}
		}
	}()
	// A completed handler may wait behind a sibling's SQL transaction.
	// Keep renewing until the journal has accepted or fenced its result.
	finish := func(err error) {
		close(heartbeatStop)
		<-heartbeatDone
		scope.active.Store(false)
		end(err)
		cancel()
	}
	binding := n.bindings[spec.Operation.Key()]
	var result json.RawMessage
	var runErr error
	if spec.Operation.Atomic && !t.Undo {
		scope.atomicHandler = true
		runErr = n.update(ctx, key, nil, func(s *runState, tx store.Transaction) error {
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

			result, err = safeAtomic(binding, Transaction{Call: c, tx: tx}, current.Input)
			err = c.closeHandler(err)
			if err != nil {
				return err
			}

			if err := n.checkResultSize(s, current, result); err != nil {
				return err
			}

			n.finish(s, current, success, result, nil, tx.Now().UnixMilli())

			return nil
		})
		if runErr == nil {
			finish(nil)

			return nil
		}
	} else {
		result, runErr = safeInvoke(binding, c, t.Input, t.Undo)
		runErr = c.closeHandler(runErr)
	}
	scope.closed.Store(true)

	return &taskResult{t, result, runErr, finish}
}

func (n *Node) complete(ctx context.Context, key store.Key, group []*taskResult) error {
	// Successful atomic handlers already committed their own result.
	results := group[:0]

	for _, r := range group {
		if r != nil {
			results = append(results, r)
		}
	}

	if len(results) == 0 {
		return nil
	}

	finishCtx, cancel := detached(ctx)
	defer cancel()

	err := n.update(finishCtx, key, nil, func(s *runState, tx store.Transaction) error {
		now := tx.Now().UnixMilli()
		changed := false

		for _, r := range results {
			current := s.Tasks[r.task.ID]

			// An atomic SQL commit may have succeeded despite a lost reply.
			if current != nil && current.Phase.terminal() {
				continue
			}

			if !current.ownsLease(r.task.Token, now) {
				r.err = ErrFenced
				continue
			}

			n.applyResult(s, current, r, now)
			changed = true
		}

		if !changed {
			return errUnchanged
		}

		return nil
	})

	for _, r := range results {
		r.end(errors.Join(r.err, err))
	}

	return err
}

func (n *Node) applyResult(s *runState, current *taskState, r *taskResult, now int64) {
	if r.err == nil {
		if p := pendingEffect(current); p != nil {
			r.err = p
		}
	}

	if r.err == nil {
		r.err = pendingSignal(current, now)
	}

	if r.err == nil {
		r.err = n.checkResultSize(s, current, r.output)
	}

	if r.err == nil {
		n.finish(s, current, success, r.output, nil, now)

		return
	}

	problem := failure(r.err, NeedsAttention)

	if problem.Kind == Rejected && hasUncertainEffect(current) {
		problem = &Failure{Kind: NeedsAttention, Code: "unresolved_effects_before_rejection"}
	}

	if problem.Kind == Rejected && hasSuccessfulEffect(current) {
		problem = &Failure{Kind: NeedsAttention, Code: "partial_step_effects"}
	}

	if (problem.Kind == Uncertain || problem.Kind == Pending) && !hasUncertainEffect(current) &&
		len(current.WaitDeadlines) == 0 {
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

		if !parkSignal(current, r.task.Signals, now) {
			delay := problem.Delay

			if delay <= 0 {
				delay = n.backoff(current.Attempt, current.ID)
			}

			current.NextAt = now + min(delay, n.cfg.RetryMax).Milliseconds()
		}

		n.progress(s, current, now)
	}
}

func safeInvoke(b Binding, c Call, input json.RawMessage, undo bool) (out json.RawMessage, err error) {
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

func safeAtomic(b Binding, tx Transaction, input json.RawMessage) (out json.RawMessage, err error) {
	defer func() {
		if recover() != nil {
			out = nil
			err = Attention("atomic_handler_panic")
		}
	}()

	return b.atomic(tx, input)
}
