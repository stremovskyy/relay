package relay

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSleepReplaysOncePerName(t *testing.T) {
	ctx := context.Background()
	var deadline time.Time
	c, run, step := startSignalTest(t, 1, func(call Call, _ string) (string, error) {
		if err := Sleep(call, "pause", time.Minute); err != nil {
			return "", err
		}

		if err := SleepUntil(call, "open", deadline); err != nil {
			return "", err
		}

		return "ready", nil
	})
	n := c.nodes[0]
	start := c.clock.Now()
	deadline = start.Add(time.Hour + time.Nanosecond)
	check := func(attempt int, at time.Time) {
		t.Helper()

		if err := n.Tick(ctx); err != nil {
			t.Fatal(err)
		}

		info, err := n.Inspect(ctx, run.Tenant, run.ID)
		if err != nil {
			t.Fatal(err)
		}

		s := info.Steps[step]

		if s.Attempt != attempt || s.NextAt != at.UnixMilli() || s.LeaseUntil != 0 || s.Code != timerPending {
			t.Fatalf("sleep %d until %s: %+v", attempt, at, s)
		}
	}

	check(1, start.Add(time.Minute))

	if err := n.Signal(ctx, run.Tenant, run.ID, step, "pause", "event", "wake"); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}

	c.clock.Advance(time.Minute - time.Millisecond)
	check(1, start.Add(time.Minute))
	c.clock.Advance(time.Millisecond)
	check(2, start.Add(time.Hour+time.Millisecond))
	c.clock.Advance(59 * time.Minute)
	check(2, start.Add(time.Hour+time.Millisecond))
	c.clock.Advance(time.Millisecond)
	c.pump(t, 1)
	s, err := run.Snapshot(ctx)

	if err != nil || s.State != Succeeded || s.Steps[step].Attempt != 3 || string(s.Result) != `"ready"` {
		t.Fatalf("sleep: %+v, %v", s, err)
	}
}

func TestSleepSurvivesLostCompletion(t *testing.T) {
	ctx := context.Background()
	c, run, step := startSignalTest(t, 2, func(call Call, input string) (string, error) {
		return input, Sleep(call, "pause", time.Hour)
	})
	n := c.nodes[0]
	key := n.key(run.Tenant, run.ID)
	due := c.clock.Now().Add(time.Hour)
	claim := claimWindow(t, n, key, 1)[0]
	stale := n.execute(ctx, key, claim)

	// The timer committed, but the worker lost its lease before parking.
	c.clock.Advance(2 * n.cfg.Lease)
	c.pump(t, 1)

	if _, err := n.complete(ctx, key, []*taskResult{stale}, false); err != nil || !errors.Is(stale.err, ErrFenced) {
		t.Fatalf("stale completion: %v, %v", stale.err, err)
	}

	row, err := n.cfg.Store.Get(ctx, key)

	if err != nil || row.WakeAt != due.UnixMilli() {
		t.Fatalf("timer moved to %d, want %d: %v", row.WakeAt, due.UnixMilli(), err)
	}

	c.clock.Advance(due.Sub(c.clock.Now()))
	c.pump(t, 1)
	s, err := run.Snapshot(ctx)

	if err != nil || s.State != Succeeded || s.Steps[step].Attempt != 3 {
		t.Fatal(s, err)
	}
}

func TestAwaitUntilUsesSignalReceiptTime(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		armed, deliver, atDeadline bool
		want                       string
	}{
		{"missing", true, false, false, "expired"},
		{"on_time", true, true, false, "ok"},
		{"at_deadline", true, true, true, "expired"},
		{"before_handler", false, true, false, "ok"},
		{"late_before_handler", false, true, true, "expired"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			var deadline time.Time
			c, run, step := startSignalTest(t, 1, func(call Call, _ string) (string, error) {
				value, err := AwaitUntil[string](call, "approved", deadline)

				if errors.Is(err, ErrDeadlineExceeded) {
					return "expired", nil
				}

				return value, err
			})
			n := c.nodes[0]
			deadline = c.clock.Now().Add(24 * time.Hour)

			if tc.armed {
				c.pump(t, 1)
				row, err := n.cfg.Store.Get(ctx, n.key(run.Tenant, run.ID))

				if err != nil || row.WakeAt != deadline.UnixMilli() {
					t.Fatalf("wake %d, err %v", row.WakeAt, err)
				}
			}

			c.clock.Advance(deadline.Sub(c.clock.Now()) - time.Millisecond)

			if tc.atDeadline {
				c.clock.Advance(time.Millisecond)
			}

			if tc.deliver {
				err := n.Signal(ctx, run.Tenant, run.ID, step, "approved", "event", "ok")
				if tc.armed && tc.atDeadline {
					if !errors.Is(err, ErrTooLate) {
						t.Fatal(err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
			}

			c.clock.Advance(time.Hour)
			c.pump(t, 1)
			s, err := run.Snapshot(ctx)

			if err != nil || s.State != Succeeded || string(s.Result) != `"`+tc.want+`"` {
				t.Fatalf("want %s, got %+v, %v", tc.want, s, err)
			}
		})
	}
}

func TestAwaitUntilDeliveryDuringHandler(t *testing.T) {
	ctx := context.Background()
	var deadline time.Time
	var client *Node
	c, run, _ := startSignalTest(t, 1, func(call Call, _ string) (string, error) {
		value, err := AwaitUntil[string](call, "done", deadline)

		if call.Attempt() == 1 {
			if err := client.Signal(ctx, call.Tenant(), call.RunID(), call.StepID(), "done", "event", "ok"); err != nil {
				t.Error(err)
			}
		}

		return value, err
	})
	deadline = c.clock.Now().Add(time.Hour)
	var err error
	client, err = NewClient(c.nodes[0].cfg)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 2)
	s, err := run.Snapshot(ctx)

	if err != nil || s.State != Succeeded || string(s.Result) != `"ok"` {
		t.Fatal(s, err)
	}
}

func TestCancelSleepingItems(t *testing.T) {
	ctx := context.Background()
	c, flow := batchWorker(t, func(call Call, v int) (int, error) {
		return v, Sleep(call, "pause", 24*time.Hour)
	})
	run, err := registered(t, c.nodes[0], flow).ForTenant("tenant").
		WithKey("request").
		WithInput([]int{1, 2, 3}).
		Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 1)

	if err := run.Cancel(ctx); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 1)
	s, err := run.Snapshot(ctx)

	if err != nil || s.State != Cancelled {
		t.Fatal(s, err)
	}
}

func TestAwaitUntilUnhandledExpirySurvivesResume(t *testing.T) {
	ctx := context.Background()
	var deadline time.Time
	c, run, step := startSignalTest(t, 1, func(call Call, _ string) (string, error) {
		return AwaitUntil[string](call, "reply", deadline)
	})
	deadline = c.clock.Now()
	n := c.nodes[0]
	c.pump(t, 1)

	if err := n.Resume(ctx, run.Tenant, run.ID, step); err != nil {
		t.Fatal(err)
	}

	if err := n.Signal(ctx, run.Tenant, run.ID, step, "reply", "event", "late"); !errors.Is(err, ErrTooLate) {
		t.Fatal(err)
	}

	c.pump(t, 1)
	s, err := run.Snapshot(ctx)

	if err != nil || s.State != RequiresAttention || s.Code != "deadline_exceeded" || s.Steps[step].Attempt != 2 {
		t.Fatal(s, err)
	}
}

func TestRecheckReusesWakeAcrossSignals(t *testing.T) {
	ctx := context.Background()
	c, r, step := startSignalTest(t, 1, func(call Call, in string) (string, error) {
		if call.Attempt() <= 65 {
			return "", Recheck(call, time.Minute)
		}

		return in, nil
	})
	n := c.nodes[0]
	c.pump(t, 1)

	for range 2 {
		if err := n.Signal(ctx, r.Tenant, r.ID, step, "done", "key", "hint"); err != nil {
			t.Fatal(err)
		}

		c.pump(t, 1)
	}

	s, err := r.Snapshot(ctx)

	if err != nil || s.Steps[step].Attempt != 2 {
		t.Fatalf("duplicate wake: %+v %v", s, err)
	}

	key := n.key(r.Tenant, r.ID)
	before, err := n.cfg.Store.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}

	for range 64 {
		c.clock.Advance(time.Minute)
		c.pump(t, 1)
	}

	after, err := n.cfg.Store.Get(ctx, key)

	if err != nil || after.Revision-before.Revision != 128 {
		t.Fatalf("journal writes: %d %v", after.Revision-before.Revision, err)
	}

	state, err := n.decodeState(after)

	if err != nil || len(state.Tasks[step].Timers) != 0 || state.Snapshot.State != Succeeded {
		t.Fatalf("recheck: %+v %v", state, err)
	}
}

func TestNewSignalOnlyWakesConfirmedProviderPoll(t *testing.T) {
	for _, when := range []string{"during", "parked", "unknown"} {
		t.Run(when, func(t *testing.T) {
			ctx := context.Background()
			var signal func()
			var key string
			resolves := 0
			adapter := AdapterFuncs[string, string]{
				ExecuteFunc: func(_ context.Context, inv Invocation, _ string) (string, error) {
					if key != "" {
						t.Fatal("repeated Execute")
					}

					key = inv.Key

					if when == "during" {
						signal()
					}

					if when == "unknown" {
						return "", Unknown("timeout", time.Hour)
					}

					return "", Awaiting("pending", time.Hour)
				},
				ResolveFunc: func(_ context.Context, inv Invocation, _ string) (string, error) {
					resolves++

					if inv.Key != key {
						t.Fatal("new invocation key")
					}

					return "provider", nil
				},
			}
			c, r, step := startSignalTest(
				t,
				2,
				func(call Call, in string) (string, error) { return Effect(call, "charge", adapter, in) },
			)
			n := c.nodes[0]
			signal = func() {
				if err := n.Signal(ctx, r.Tenant, r.ID, step, "done", "key", "hint"); err != nil {
					t.Fatal(err)
				}
			}
			c.pump(t, 1)

			if when != "during" {
				signal()
			}

			c.pump(t, 1)

			if when == "unknown" {
				if resolves != 0 {
					t.Fatal("skipped retry backoff")
				}

				c.clock.Advance(time.Hour)
				c.pump(t, 1)
			}

			result, err := r.Snapshot(ctx)

			if err != nil || resolves != 1 || result.State != Succeeded || string(result.Result) != "\"provider\"" {
				t.Fatalf("resolves %d, %+v %v", resolves, result, err)
			}
		})
	}
}
