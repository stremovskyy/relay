package control

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/stremovskyy/relay/examples/prism"
)

const interval = 200 * time.Millisecond

// Each replica publishes one bounded, cumulative snapshot. Peaks capture
// handlers shorter than a browser poll, even a single scalar operation.
type sample struct {
	Role                   string
	Runs                   map[string]int   `json:",omitempty"`
	Waiting                map[string]int64 `json:",omitempty"`
	BusyMicros, WaitMicros int64
	Waits                  int64
	Measured               int64
	At                     int64
	Active, Peak           int
	Calls                  int64
	Items                  map[string]int64
	Last                   string
	Number                 *prism.Number `json:",omitempty"`
	History                []byte
}

func (s *sample) advance(now int64) {
	step := interval.Milliseconds()
	tick := now - now%step

	if tick <= s.At {
		return
	}

	n := min(len(s.History), int((tick-s.At)/step))
	copy(s.History, s.History[n:])

	for i := len(s.History) - n; i < len(s.History); i++ {
		s.History[i] = byte(s.Active)
	}

	s.At = tick
}

// Activity only holds a local lock while accounting. No operation waits
// for Redis, and a late completion cannot change the next frame's counters.
type Activity struct {
	mu            sync.Mutex
	frame         int64
	data          sample
	dirty         bool
	updated       time.Time
	busy, waiting time.Duration
	next          int
	stop, done    chan struct{}
}

func Track(role, id string) *Activity {
	a := &Activity{stop: make(chan struct{}), done: make(chan struct{})}
	a.data.Role = role
	go a.publish(id)

	return a
}

func (a *Activity) Close() {
	close(a.stop)
	<-a.done
}

// Integrate handler occupancy, including calls still in progress. Waiting
// is a subset of busy time. Concurrent calls contribute separately.
func (a *Activity) measure() {
	now := time.Now()
	s := &a.data

	if !a.updated.IsZero() {
		elapsed := now.Sub(a.updated)
		a.busy += elapsed * time.Duration(s.Active)
		a.waiting += elapsed * time.Duration(len(s.Waiting))
		s.BusyMicros = a.busy.Microseconds()
		s.WaitMicros = a.waiting.Microseconds()
	}

	a.updated = now
	s.Measured = now.UnixMilli()
	s.advance(s.Measured)
}

// Wait records only the interval inside a child run's Wait. Multiple
// handlers may be watching the same idempotent run at the same time.
func (a *Activity) Wait(frame int64, run string) func() {
	a.mu.Lock()
	defer a.mu.Unlock()

	if frame != a.frame {
		return func() {}
	}

	a.measure()
	a.next++
	key := fmt.Sprintf("%s/%d", run, a.next)
	a.data.Waiting[key] = a.data.Measured
	a.data.Waits++

	return func() {
		a.mu.Lock()
		defer a.mu.Unlock()

		if frame == a.frame {
			a.measure()
			delete(a.data.Waiting, key)
		}
	}
}

func (a *Activity) Begin(frame int64, run, op string, items int) func() {
	a.mu.Lock()
	defer a.mu.Unlock()

	if frame < a.frame {
		return func() {}
	}

	if frame != a.frame || a.data.History == nil {
		a.frame = frame
		a.busy, a.waiting = 0, 0
		a.data = sample{
			Role:    a.data.Role,
			History: make([]byte, 100),
			Items:   map[string]int64{},
			Runs:    map[string]int{},
			Waiting: map[string]int64{},
		}
	}

	s := &a.data
	a.measure()

	if run != "" {
		s.Runs[run]++
	}

	s.Active++
	s.Peak = max(s.Peak, s.Active)
	i := len(s.History) - 1
	s.History[i] = max(s.History[i], byte(s.Active))
	s.Calls++
	s.Items[op] += int64(items)
	s.Last = op
	a.dirty = true

	return func() {
		a.mu.Lock()
		defer a.mu.Unlock()

		if a.frame == frame {
			a.measure()

			if run != "" {
				a.data.Runs[run]--

				if a.data.Runs[run] == 0 {
					delete(a.data.Runs, run)
				}
			}

			a.data.Active--
			a.dirty = true
		}
	}
}

// Example keeps one evaluated lane. The totals cover every lane.
func (a *Activity) Example(input prism.Columns, value float64) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if input.Frame != a.frame {
		return
	}

	n := &prism.Number{Op: input.Op, A: input.A[0], Value: value}

	if len(input.B) > 0 {
		n.B = input.B[0]
	}

	a.data.Number = n
}

func activityKey(frame int64) string { return fmt.Sprintf("prism:live:%d", frame) }

func (a *Activity) snapshot() (int64, []byte) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if !a.dirty && a.data.Active == 0 {
		return 0, nil
	}

	a.measure()
	raw, _ := json.Marshal(a.data)
	a.dirty = false

	return a.frame, raw
}

func (a *Activity) publish(id string) {
	defer close(a.done)

	broker := Open()
	defer broker.Close()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		stopping := false

		select {
		case <-a.stop:
			stopping = true
		case <-ticker.C:
		}

		if frame, raw := a.snapshot(); raw != nil {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			pipe := broker.TxPipeline()
			key := activityKey(frame)
			pipe.HSet(ctx, key, id, raw)
			pipe.Expire(ctx, key, 15*time.Minute)
			_, err := pipe.Exec(ctx)
			cancel()

			if err != nil {
				a.mu.Lock()
				a.dirty = true
				a.mu.Unlock()
			}
		}

		if stopping {
			return
		}
	}
}

// A missing snapshot never blocks frame delivery or changes the journal.
func (b Broker) Activity(ctx context.Context, frame int64) map[string]json.RawMessage {
	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	entries, err := b.HGetAll(ctx, activityKey(frame)).Result()
	if err != nil {
		return nil
	}

	out := make(map[string]json.RawMessage, len(entries))

	for id, raw := range entries {
		if json.Valid([]byte(raw)) {
			out[id] = json.RawMessage(raw)
		}
	}

	return out
}
