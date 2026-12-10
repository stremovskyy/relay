package relay

import (
	"context"
	"sync"
	"time"

	"github.com/stremovskyy/relay/store"
)

// The first caller flushes the group. Every caller keeps its worker slot
// and owns its callback until the store has returned.
type resultQueue struct {
	mu      sync.Mutex
	pending *resultBatch
}

const maxResultBatch = 8

type resultBatch struct {
	changes []store.Change
	ready   chan struct{}
	done    chan struct{}
	err     error
}

func (b *resultBatch) accepts(key store.Key) bool {
	for _, change := range b.changes {
		if change.Key.Tenant != key.Tenant || change.Key.Run == key.Run {
			return false
		}
	}

	return true
}

func (q *resultQueue) join(
	ctx context.Context,
	key store.Key,
	apply func(store.Transaction) error,
) (*resultBatch, int) {
	q.mu.Lock()
	defer q.mu.Unlock()

	b := q.pending

	if b != nil && !b.accepts(key) {
		close(b.ready)
		b = nil
	}

	if b == nil {
		b = &resultBatch{ready: make(chan struct{}), done: make(chan struct{})}
		q.pending = b
	}

	index := len(b.changes)
	b.changes = append(b.changes, store.Change{Key: key, Apply: func(tx store.Transaction) error {
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := apply(tx); err != nil {
			return err
		}

		return ctx.Err()
	}})

	if len(b.changes) == maxResultBatch {
		close(b.ready)
		q.pending = nil
	}

	return b, index
}

func (n *Node) commitResult(ctx context.Context, key store.Key, apply func(store.Transaction) error) error {
	w := n.worker.Load()
	writer, ok := n.cfg.Store.(store.BatchUpdater)

	if w == nil || !ok || n.cfg.Concurrency == 1 {
		return n.cfg.Store.Update(ctx, key, apply)
	}

	q := &w.results
	b, index := q.join(ctx, key, apply)
	if index == 0 {
		timer := time.NewTimer(n.cfg.ResultBatchDelay)

		select {
		case <-timer.C:
		case <-b.ready:
		case <-ctx.Done():
		}

		timer.Stop()

		q.mu.Lock()

		if q.pending == b {
			q.pending = nil
		}

		q.mu.Unlock()

		if len(b.changes) == 1 {
			return n.cfg.Store.Update(ctx, key, apply)
		}

		// Cancellation of the leader must not cancel unrelated writes.
		writeCtx, cancel := detached(ctx)
		b.err = writer.UpdateBatch(writeCtx, b.changes)
		cancel()
		close(b.done)
	} else {
		<-b.done
	}

	if b.err != nil {
		return b.err
	}

	return b.changes[index].Err
}
