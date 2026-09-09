// Package memory provides a controllable in-process transport for tests.
package memory

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Packet contains an envelope and its destination service.
type Packet struct {
	Target string
	Body   []byte
}

// Transport queues packets in process for tests of delivery and recovery.
type Transport struct {
	mu          sync.Mutex
	packets     []Packet
	unavailable map[string]bool

	filter func(Packet) (copies int, err error)
}

// New returns an empty transport with all destinations available.
func New() *Transport { return &Transport{unavailable: map[string]bool{}} }

// Filter can simulate acknowledged loss, duplicate publication, and failures.
// It runs without the transport lock. Configure it before concurrent use.
func (t *Transport) Filter(fn func(Packet) (int, error)) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.filter = fn
}

func (t *Transport) Unavailable(service string, yes bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.unavailable[service] = yes
}

func (t *Transport) Publish(ctx context.Context, target string, body []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	t.mu.Lock()
	down := t.unavailable[target]
	filter := t.filter
	t.mu.Unlock()

	if down {
		return errors.New("memory transport: unavailable")
	}

	p := Packet{Target: target, Body: append([]byte(nil), body...)}
	copies := 1

	if filter != nil {
		var err error
		copies, err = filter(p)
		if err != nil {
			return err
		}
	}

	if copies < 0 || copies > 100 {
		return errors.New("memory transport: invalid copy count")
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	for i := 0; i < copies; i++ {
		t.packets = append(t.packets, Packet{Target: target, Body: append([]byte(nil), body...)})
	}

	return nil
}

func (t *Transport) take(service string) (Packet, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	for i, p := range t.packets {
		if p.Target == service {
			t.packets = append(t.packets[:i], t.packets[i+1:]...)

			return p, true
		}
	}

	return Packet{}, false
}

func (t *Transport) Drain(
	ctx context.Context,
	service string,
	accept func(context.Context, []byte) error,
	limit int,
) (int, error) {
	count := 0

	for count < limit {
		if err := ctx.Err(); err != nil {
			return count, err
		}

		p, ok := t.take(service)

		if !ok {
			return count, nil
		}

		if err := accept(ctx, p.Body); err != nil {
			t.mu.Lock()
			t.packets = append(t.packets, p)
			t.mu.Unlock()

			return count, err
		}

		count++
	}

	return count, nil
}

func (t *Transport) Consume(ctx context.Context, service string, accept func(context.Context, []byte) error) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		_, _ = t.Drain(ctx, service, accept, 64)

		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (t *Transport) Pending() int { t.mu.Lock(); defer t.mu.Unlock(); return len(t.packets) }
func (t *Transport) Reverse() {
	t.mu.Lock()
	defer t.mu.Unlock()

	for i, j := 0, len(t.packets)-1; i < j; i, j = i+1, j-1 {
		t.packets[i], t.packets[j] = t.packets[j], t.packets[i]
	}
}
