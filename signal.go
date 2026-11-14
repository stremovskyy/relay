package relay

import (
	"context"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/stremovskyy/relay/internal/routing"
	"github.com/stremovskyy/relay/store"
)

const (
	signalPending = "signal_pending"
	signalExpired = "signal_deadline_expired"
)

// Signal persists a webhook-like result even before Await is called, provided
// the participant has durably accepted the run. The HTTP application must
// authenticate and authorize the webhook and derive tenant/run/step itself.
// Await retains late callbacks for Resume. An armed AwaitUntil rejects them.
// Signals never automatically overwrite a definitive external effect result.
func (n *Node) Signal(ctx context.Context, tenant, id, step, name, key string, value any) error {
	if !routing.ValidIdentifier(name) || key == "" || len(key) > 512 || !utf8.ValidString(key) {
		return errors.New("relay: invalid signal identity")
	}

	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}

	if len(raw) > n.valueLimit() {
		return errors.New("relay: signal exceeds value limit")
	}

	return n.update(ctx, n.key(tenant, id), nil, func(s *runState, tx store.Transaction) error {
		t, err := n.findItem(s, step)
		if err != nil {
			return err
		}

		if s.delegated(t) {
			return store.ErrNotFound
		}

		if old, ok := t.Signals[name]; ok {
			if old.Key != key || old.Hash != digest(raw) {
				return ErrConflict
			}

			return errUnchanged
		}

		if t.Phase.terminal() {
			return ErrTooLate
		}

		if len(t.Signals) >= 64 {
			return Attention("signal_limit")
		}

		now := tx.Now().UnixMilli()
		deadline, awaited := t.WaitDeadlines[name]
		timer, armed := t.Timers[name]

		if armed {
			if !timer.Signal {
				return ErrConflict
			}

			if timer.Done || now >= timer.At {
				return ErrTooLate
			}
		}

		t.Signals[name] = signalState{
			Key: key, Hash: digest(raw), Value: raw, ReceivedAt: now, Late: awaited && now >= deadline,
		}

		if s.Tasks[step] == nil {
			p := s.Tasks[t.Parent].Pages

			if p.Signals == nil {
				p.Signals = map[string]map[string]signalState{}
			}

			p.Signals[step] = t.Signals
		}

		if ((awaited || armed) && waitingForEvent(t)) || polling(t) {
			t.NextAt = min(t.NextAt, now)
		}

		return nil
	})
}

// A new signal only asks the worker to check again. In particular it
// cannot confirm an effect or bypass backoff for an ambiguous outcome.
func polling(t *taskState) bool {
	return t.Phase == retrying && t.Problem != nil && t.Problem.Kind == Pending &&
		(awaitingProvider(t) || (t.Problem.Code == recheckPending && len(t.Effects) == 0))
}

// Await parks the task until delivery or its original deadline without blocking
// a goroutine or consuming the retry budget. Expiry requires attention.
func Await[O any](c Call, name string, timeout time.Duration) (O, error) {
	return managed(c, func() (O, error) { return await[O](c, name, timeout) })
}

func await[O any](c Call, name string, timeout time.Duration) (O, error) {
	var out O

	if !routing.ValidIdentifier(name) || timeout <= 0 {
		return out, ErrInvalidCall
	}

	var pending error
	err := c.scope.node.update(c.Context(), c.scope.key, nil, func(s *runState, tx store.Transaction) error {
		t, err := checkTask(s, c, tx.Now().UnixMilli())
		if err != nil {
			return err
		}

		if _, used := t.Timers[name]; used {
			return ErrConflict
		}

		if signal, ok := t.Signals[name]; ok {
			if signal.Late {
				return Attention(signalExpired)
			}

			out, err = decode[O](signal.Value)
			if err != nil {
				return Attention("invalid_signal_payload")
			}

			return nil
		}

		deadline, ok := t.WaitDeadlines[name]

		if !ok {
			if len(t.WaitDeadlines)+len(t.Timers) >= maxWaits {
				return Attention("wait_limit")
			}

			deadline = tx.Now().UnixMilli() + max(1, timeout.Milliseconds())
			t.WaitDeadlines[name] = deadline
		}

		pending = waitUntilSignal(deadline, tx.Now().UnixMilli())

		return nil
	})
	if err != nil {
		return out, err
	}

	return out, pending
}

func waitUntilSignal(deadline, now int64) error {
	if deadline <= now {
		return Attention(signalExpired)
	}

	return Awaiting(signalPending, time.Duration(deadline-now)*time.Millisecond)
}

func signalDeadline(t *taskState) int64 {
	next := store.Idle

	for name, deadline := range t.WaitDeadlines {
		if signal, ok := t.Signals[name]; !ok || signal.Late {
			next = min(next, deadline)
		}
	}

	return next
}

// A handler cannot report success while a registered wait is outstanding.
func pendingWait(t *taskState, now int64) error {
	if deadline := signalDeadline(t); deadline != store.Idle {
		return waitUntilSignal(deadline, now)
	}

	for _, timer := range t.Timers {
		if !timer.Done {
			// A pending call already has a managed failure. Reaching this
			// branch means the handler skipped the timer on replay.
			return Attention("timer_not_resumed")
		}
	}

	return nil
}

func trackedWait(t *taskState, p *Failure) bool {
	return p != nil && p.Kind == Pending &&
		((p.Code == signalPending && len(t.WaitDeadlines) != 0) ||
			(p.Code == timerPending && len(t.Timers) != 0))
}

func waitingForEvent(t *taskState) bool {
	return t.Phase == retrying && trackedWait(t, t.Problem) && pendingEffect(t) == nil
}

func parkWait(t *taskState, atClaim map[string]signalState, now int64) bool {
	if !waitingForEvent(t) {
		return false
	}

	next := signalDeadline(t)

	for name, timer := range t.Timers {
		if timer.Done {
			continue
		}

		next = min(next, timer.At)

		if _, delivered := t.Signals[name]; timer.Signal && delivered {
			next = min(next, now)
		}
	}

	// Signal cannot wake an executing task. Recheck under the completion
	// lock so a callback between Await and handler return is never lost.
	for name := range t.WaitDeadlines {
		if _, seen := atClaim[name]; !seen {
			if _, delivered := t.Signals[name]; delivered {
				next = min(next, now)
				break
			}
		}
	}

	if next == store.Idle {
		return false
	}

	t.NextAt = next
	// Attempt and fencing tokens stay monotonic. Credit just this suspension,
	// preserving any prior failures against MaxAttempts.
	t.RetryBase++

	return true
}
