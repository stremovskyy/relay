package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stremovskyy/relay"
)

// Count at Relay's two boundaries. A handler attempt, a published envelope
// and an Each result are different things, especially during recovery.
type meter struct {
	relay.Transport

	attempts, retries, published, bytes atomic.Uint64
}

func (m *meter) Attempt(ctx context.Context, info relay.AttemptInfo) (context.Context, func(error)) {
	m.attempts.Add(1)

	if info.Attempt > 1 {
		m.retries.Add(1)
	}

	return ctx, nil
}

func (m *meter) Publish(ctx context.Context, service string, body []byte) error {
	if err := m.Transport.Publish(ctx, service, body); err != nil {
		return err
	}

	m.published.Add(1)
	m.bytes.Add(uint64(len(body)))

	return nil
}

type instance struct {
	Service, Worker                     string
	Attempts, Retries, Published, Bytes uint64
	Seen                                int64
	Recent                              bool
}

const reports = "virtualcpu:reports"

// A snapshot per process keeps telemetry off the gate path. Overwrite on
// each heartbeat so a retried write never adds the same work twice.
func (m *meter) report(ctx context.Context, broker *redis.Client, role, id string) func() {
	boot := rand.Text()
	ctx, cancel := context.WithCancel(ctx)
	send := func(ctx context.Context) {
		data, _ := json.Marshal(instance{
			Service: role, Worker: id, Seen: time.Now().UnixMilli(),
			Attempts: m.attempts.Load(), Retries: m.retries.Load(),
			Published: m.published.Load(), Bytes: m.bytes.Load(),
		})
		// Best effort. A missed heartbeat ages out in the UI.
		broker.HSet(ctx, reports, boot, data)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)

		tick := time.NewTicker(500 * time.Millisecond)
		defer tick.Stop()

		for {
			send(ctx)

			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()

	return func() {
		// A scale-down can immediately follow the last result in a trial.
		cancel()
		<-done
		final, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()

		send(final)
	}
}

func instances(ctx context.Context, broker *redis.Client) ([]instance, error) {
	data, err := broker.HVals(ctx, reports).Result()
	if err != nil {
		return nil, err
	}

	// A restarted Compose container can retain its hostname.
	nodes := map[string]instance{}
	cutoff := time.Now().Add(-4 * time.Second).UnixMilli()

	for _, record := range data {
		var n instance

		if err := json.Unmarshal([]byte(record), &n); err != nil {
			return nil, err
		}

		key := n.Service + "/" + n.Worker
		prev := nodes[key]
		n.Attempts += prev.Attempts
		n.Retries += prev.Retries
		n.Published += prev.Published
		n.Bytes += prev.Bytes
		n.Seen = max(n.Seen, prev.Seen)
		n.Recent = n.Seen >= cutoff
		nodes[key] = n
	}

	return slices.SortedFunc(maps.Values(nodes), func(a, b instance) int {
		return strings.Compare(a.Service+a.Worker, b.Service+b.Worker)
	}), nil
}

func cluster(broker *redis.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		nodes, err := instances(ctx, broker)
		if err != nil {
			http.Error(w, "instance reports unavailable", http.StatusServiceUnavailable)

			return
		}

		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(nodes)
	}
}
