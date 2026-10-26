package relay

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"time"
)

// RetryPolicy overrides the worker's retry settings for one operation.
// Zero fields inherit the corresponding Config values. An explicit MinDelay
// also sets a floor for requested retries and jittered backoff.
type RetryPolicy struct {
	MaxAttempts int           `json:"max_attempts,omitempty"`
	MinDelay    time.Duration `json:"min_delay,omitempty"`
	MaxDelay    time.Duration `json:"max_delay,omitempty"`
}

// WithRetry records the policy in the workflow plan. Changes require a new plan version.
func (op Operation[I, O]) WithRetry(policy RetryPolicy) Operation[I, O] {
	return op.configure(func(s *OperationSpec) {
		s.Retry = nil

		if policy != (RetryPolicy{}) {
			s.Retry = &policy
		}
	})
}

func (p RetryPolicy) valid() bool {
	return p.MaxAttempts >= 0 && p.MinDelay >= 0 && p.MaxDelay >= 0 &&
		(p.MaxDelay == 0 || p.MinDelay <= p.MaxDelay)
}

func (cfg *Config) retryPolicy(override *RetryPolicy) RetryPolicy {
	var p RetryPolicy

	if override != nil {
		p = *override
	}

	setDefault(&p.MaxAttempts, cfg.MaxAttempts)
	setDefault(&p.MinDelay, cfg.RetryMin)
	setDefault(&p.MaxDelay, cfg.RetryMax)

	return p
}

func (p RetryPolicy) backoff(attempt int, key string) time.Duration {
	d := p.MinDelay

	for i := 1; i < attempt && d < p.MaxDelay; i++ {
		if d > p.MaxDelay/2 {
			d = p.MaxDelay
			break
		}

		d *= 2
	}

	// Deterministic jitter in [50%,100%], stable across restarts.
	h := sha256.Sum256([]byte(fmt.Sprintf("%s:%d", key, attempt)))
	fraction := binary.BigEndian.Uint64(h[:8]) % 500001
	delay := d/2 + time.Duration((int64(d)/1000000)*int64(fraction))

	return max(delay, time.Millisecond)
}

func (n *Node) scheduleRetry(t *taskState, override *RetryPolicy, now int64) {
	p := n.cfg.retryPolicy(override)
	delay := t.Problem.Delay

	attempt := t.Attempt - t.RetryBase

	if t.Problem.Kind == Pending && (t.Problem.recheck || awaitingProvider(t)) {
		t.RetryBase++

		if delay > 0 {
			t.NextAt = wakeMillis(time.UnixMilli(now).Add(delay))

			return
		}

		// Without a provider interval, keep backing off across polls.
		attempt = t.Attempt
	}

	if delay <= 0 {
		delay = p.backoff(attempt, t.ID)
	}

	if override != nil {
		delay = max(delay, override.MinDelay)
	}

	t.NextAt = wakeMillis(time.UnixMilli(now).Add(min(delay, p.MaxDelay)))
}
