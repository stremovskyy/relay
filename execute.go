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

func (n *Node) process(ctx context.Context, key store.Key) error {
	deliveryErr := n.flush(ctx, key)
	var selected *taskState
	var spec NodeSpec
	err := n.update(ctx, key, nil, func(s *runState, tx store.Transaction) error {
		now := tx.Now().UnixMilli()

		for _, id := range sortedTasks(s) {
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

			var ok bool
			spec, ok = s.Manifest.node(t.Node)

			if !ok {
				return errors.New("relay: task operation not in plan")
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
					return errors.New("relay: final task has no authority")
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
			copy := *t
			selected = &copy
			break
		}

		return nil
	})
	if err != nil {
		return errors.Join(deliveryErr, err)
	}

	if selected == nil {
		return deliveryErr
	}

	executeErr := n.execute(ctx, key, spec, *selected)

	return errors.Join(deliveryErr, executeErr)
}

func (n *Node) execute(parent context.Context, key store.Key, spec NodeSpec, t taskState) error {
	ctx, cancel := context.WithTimeout(parent, n.cfg.AttemptTimeout)
	defer cancel()

	info := AttemptInfo{
		Namespace:    n.cfg.Namespace,
		Service:      n.cfg.Service,
		Run:          key.Run,
		Tenant:       key.Tenant,
		Step:         t.ID,
		Attempt:      t.Attempt,
		Compensation: t.Undo,
	}

	// Use persisted manifest identity, not a mutable deployment label.
	if row, err := n.cfg.Store.Get(ctx, key); err == nil {
		var s runState

		if json.Unmarshal(row.Data, &s) == nil {
			info.Workflow = s.Manifest.Name
			info.Version = s.Manifest.Version

			if n.cfg.Propagation != nil {
				ctx = n.cfg.Propagation.Extract(ctx, traceHeaders(s.Trace))
			}
		}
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
	defer scope.active.Store(false)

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
	defer func() { close(heartbeatStop); <-heartbeatDone }()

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
			end(nil)

			return nil
		}
	} else {
		result, runErr = safeInvoke(binding, c, t.Input, t.Undo)
		runErr = c.closeHandler(runErr)
	}
	scope.closed.Store(true)
	finishCtx, finishCancel := detached(ctx)
	defer finishCancel()

	err := n.update(finishCtx, key, nil, func(s *runState, tx store.Transaction) error {
		current := s.Tasks[t.ID]

		// An atomic SQL commit can succeed despite a lost commit response.
		if current != nil && current.Phase.terminal() {
			return nil
		}

		current, err := checkTask(s, c, tx.Now().UnixMilli())
		if err != nil {
			return err
		}

		if runErr == nil {
			if p := pendingEffect(current); p != nil {
				runErr = p
			}
		}

		if runErr == nil {
			runErr = pendingSignal(current, tx.Now().UnixMilli())
		}

		if runErr == nil {
			runErr = n.checkResultSize(s, current, result)
		}

		if runErr == nil {
			n.finish(s, current, success, result, nil, tx.Now().UnixMilli())

			return nil
		}

		problem := failure(runErr, NeedsAttention)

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
			n.finish(s, current, rejected, nil, problem, tx.Now().UnixMilli())

		case NeedsAttention:
			current.Phase = attention
			n.progress(s, current, tx.Now().UnixMilli())

		default:
			current.Phase = retrying

			if !parkSignal(current, t.Signals, tx.Now().UnixMilli()) {
				delay := problem.Delay

				if delay <= 0 {
					delay = n.backoff(current.Attempt, current.ID)
				}

				current.NextAt = tx.Now().UnixMilli() + min(delay, n.cfg.RetryMax).Milliseconds()
			}

			n.progress(s, current, tx.Now().UnixMilli())
		}

		return nil
	})
	end(errors.Join(runErr, err))

	if isFenced(err) {
		return nil
	}

	return err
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
