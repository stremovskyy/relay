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
	binding           *Binding
	workflow, version string
	trace             map[string]string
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

		binding := n.bindings[spec.Operation.Key()]

		if binding == nil || binding.spec != spec.Operation {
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

		tasks = append(tasks, attempt{t, binding, s.Manifest.Name, s.Manifest.Version, s.Trace})
	}

	return tasks, nil
}

// Commit lease tokens and retry deadlines before running handlers or publishing.
func (n *Node) process(ctx context.Context, key store.Key, slots int, released chan<- int) error {
	var tasks []attempt
	var messages []message
	claimStart := time.Now()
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

		if err == nil && released != nil && len(messages) == 0 {
			tasks = reserveItems(s, now, limit, tasks)
		}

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

	slotsUsed := min(slots, len(tasks))
	release(slots - slotsUsed)
	if len(tasks) == 1 {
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
	if slots < 1 || slots >= eachWindow || len(tasks) != slots || s.Stopping || len(s.Outbox) != 0 {
		return tasks
	}

	first := tasks[0]
	parent := first.task.Parent

	if parent == "" || !first.binding.spec.ReadOnly || first.binding.spec.Atomic {
		return tasks
	}

	children := s.Tasks[parent].Children

	if len(children) <= slots {
		return tasks
	}

	for i, a := range tasks {
		if a.task.ID != children[i] || a.task.Attempt != 1 {
			return tasks
		}
	}

	for _, id := range children[slots:min(len(children), reservationWaves*slots)] {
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
			refill := round < maxGroups && len(group)+len(unused) == len(tasks) && slots > 1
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
	until := time.Now().Add(min(time.Millisecond, budget))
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

func (n *Node) execute(parent context.Context, key store.Key, a attempt) *taskResult {
	t, binding := a.task, a.binding

	// The journal has committed the reservation. Only this worker owns
	// the decoded task now, so it can prepare the attempt in place.
	if t.Phase == ready {
		t.startAttempt()
	}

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
	// Most handlers finish before their first renewal. Only start a
	// heartbeat goroutine when the first lease interval actually elapses.
	interval := n.cfg.Lease / 3
	heartbeat := time.AfterFunc(interval, func() {
		defer close(heartbeatDone)

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for ctx.Err() == nil {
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
	var result json.RawMessage
	var runErr error
	if binding.spec.Atomic && !t.Undo {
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

	err := n.update(finishCtx, key, nil, func(s *runState, tx store.Transaction) error {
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

			n.applyResult(s, current, r, now)
			refill = refill && current.Phase == success && current.Parent == parent
			changed = true
		}

		if !changed {
			return errUnchanged
		}

		// Only claim siblings of the same local collection. New graph
		// dependencies, deliveries and recovery go through the normal scan.
		if refill && !s.Stopping && s.Control != nil && s.Origin == n.cfg.Service && len(s.Outbox) == 0 &&
			ctx.Err() == nil {
			collection := s.Tasks[parent]

			// Seal a fully successful window before selecting the next
			// children. Never claim a new graph dependency here.
			if p := collection.Pages; p != nil && p.Failure == nil && len(results) == len(collection.Children) &&
				p.Progress.Done+len(results) < p.Progress.Total {
				if _, err := n.advanceEach(s, collection, now); err != nil {
					return err
				}
			}

			var err error
			next, err = n.claimFrom(s, now, slots, collection.Children)

			if err == nil && len(results) > slots {
				next = reserveItems(s, now, slots, next)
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
