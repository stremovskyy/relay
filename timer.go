package relay

import (
	"time"

	"github.com/stremovskyy/relay/internal/routing"
	"github.com/stremovskyy/relay/store"
)

const (
	maxWaits       = 32
	timerPending   = "timer_pending"
	recheckPending = "recheck_pending"
)

type timerState struct {
	At     int64 `json:"at"`
	Signal bool  `json:"signal,omitempty"`
	Done   bool  `json:"done,omitempty"`
}

// Recheck suspends a read-only step until delay or a new signal. Return
// its error after a repeatable read. The next attempt reads again. Recheck
// reuses the task deadline and does not allocate a named timer.
func Recheck(c Call, delay time.Duration) error {
	_, err := managed(c, func() (Unit, error) {
		if delay <= 0 {
			return Unit{}, ErrInvalidCall
		}

		return Unit{}, &Failure{Kind: Pending, Code: recheckPending, Delay: delay, recheck: true}
	})

	return err
}

// Sleep releases the worker until delay has elapsed on the journal clock.
// A name identifies one timer per step. Return the error to suspend the handler.
func Sleep(c Call, name string, delay time.Duration) error {
	_, err := waitTimer[Unit](c, name, time.Time{}, delay, false)

	return err
}

// SleepUntil releases the worker until a fixed instant. Replaying a completed
// timer returns immediately. Use a stable deadline from the workflow input.
func SleepUntil(c Call, name string, at time.Time) error {
	_, err := waitTimer[Unit](c, name, at, 0, false)

	return err
}

// AwaitUntil waits for a signal recorded strictly before deadline. The handler
// can handle ErrDeadlineExceeded as a business outcome, even after a restart.
func AwaitUntil[O any](c Call, name string, deadline time.Time) (O, error) {
	return waitTimer[O](c, name, deadline, 0, true)
}

func waitTimer[O any](c Call, name string, at time.Time, delay time.Duration, signal bool) (O, error) {
	var expired bool
	out, err := managed(c, func() (O, error) {
		var value O

		if !routing.ValidIdentifier(name) || (at.IsZero() && delay <= 0) || at.Year() < 1 || at.Year() > 9999 {
			return value, ErrInvalidCall
		}

		var pending bool
		err := c.scope.node.update(c.Context(), c.scope.key, nil, func(s *runState, tx store.Transaction) error {
			now := tx.Now()
			t, err := checkTask(s, c, now.UnixMilli())
			if err != nil {
				return err
			}

			timer, exists, err := t.timer(name, now, at, delay, signal)
			if err != nil {
				return err
			}

			event, delivered := t.Signals[name]

			switch {
			case delivered && event.ReceivedAt < timer.At:
				value, err = decode[O](event.Value)
				if err != nil {
					return Attention("invalid_signal_payload")
				}

			case delivered || timer.Done || now.UnixMilli() >= timer.At:
				expired = signal
			default:
				pending = true
			}

			if exists && (timer.Done || pending) {
				return errUnchanged
			}

			timer.Done = !pending
			t.Timers[name] = timer

			return nil
		})

		if err == nil && pending {
			return value, Awaiting(timerPending, 0)
		}

		return value, err
	})

	// Let the handler turn expiry into a result without recording a managed failure.
	if err == nil && expired {
		return out, ErrDeadlineExceeded
	}

	return out, err
}

func (t *taskState) timer(name string, now, at time.Time, delay time.Duration, signal bool) (timerState, bool, error) {
	if _, used := t.WaitDeadlines[name]; used {
		return timerState{}, false, ErrConflict
	}

	if _, delivered := t.Signals[name]; !signal && delivered {
		return timerState{}, false, ErrConflict
	}

	if timer, ok := t.Timers[name]; ok {
		if timer.Signal != signal || (delay == 0 && timer.At != wakeMillis(at)) {
			return timerState{}, false, ErrConflict
		}

		return timer, true, nil
	}

	if len(t.Timers)+len(t.WaitDeadlines) >= maxWaits {
		return timerState{}, false, Attention("wait_limit")
	}

	if delay > 0 {
		at = now.Add(delay)
	}

	if t.Timers == nil {
		t.Timers = make(map[string]timerState)
	}

	return timerState{At: wakeMillis(at), Signal: signal}, false, nil
}

// Round up so sub-millisecond deadlines never fire early.
func wakeMillis(at time.Time) int64 {
	ms := at.UnixMilli()

	if at.Nanosecond()%int(time.Millisecond) != 0 {
		ms++
	}

	return ms
}
