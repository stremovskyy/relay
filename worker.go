package relay

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/stremovskyy/relay/store"
)

// A worker belongs to one start, including its cancellation and final error.
// Closing done publishes err to all callers waiting for that start to finish.
type worker struct {
	results    resultQueue
	ready      readyQueue
	pending    chan struct{}
	deliveries chan []message
	cancel     context.CancelFunc
	done       chan struct{}
	err        error
}

func (w *worker) wait() error {
	<-w.done

	return w.err
}

// Start checks the transport when it supports Check, scans the journal and
// launches the consumer and scheduler in the background.
// Use defer node.Stop() after a successful start. A node runs one worker at a time.
func (n *Node) Start(ctx context.Context) error {
	_, err := n.start(ctx)

	return err
}

// Stop cancels the worker, waits for handlers and transport shutdown and
// returns the worker error. It is safe to call repeatedly or before Start.
func (n *Node) Stop() error {
	w := n.worker.Load()
	if w == nil {
		return nil
	}

	w.cancel()

	return w.wait()
}

// Serve runs a worker until ctx is canceled, Stop is called or the worker fails.
// Pending runs survive shutdown. Close connections after Serve returns.
func (n *Node) Serve(ctx context.Context) error {
	w, err := n.start(ctx)
	if err != nil {
		return err
	}

	return w.wait()
}

func (n *Node) start(parent context.Context) (*worker, error) {
	if n.clientOnly {
		return nil, ErrClientOnly
	}

	if err := parent.Err(); err != nil {
		return nil, err
	}

	previous := n.worker.Load()
	if previous != nil {
		select {
		case <-previous.done:
		default:
			return nil, errors.New("relay: node already serving")
		}
	}

	ctx, cancel := context.WithCancel(parent)
	w := &worker{
		cancel: cancel, done: make(chan struct{}),
		ready:   newReadyQueue(n.cfg.Concurrency * 4),
		pending: make(chan struct{}, n.cfg.Concurrency), deliveries: make(chan []message, n.cfg.Concurrency),
	}

	if !n.worker.CompareAndSwap(previous, w) {
		cancel()

		return nil, errors.New("relay: node already serving")
	}

	keys, err := n.prepareWorker(ctx)
	if err != nil {
		cancel()
		n.worker.CompareAndSwap(w, previous)
		close(w.done)

		return nil, err
	}

	transportDone := make(chan error, 1)
	go func() {
		err := n.cfg.Transport.Consume(ctx, n.cfg.Service, n.Receive)
		if ctx.Err() != nil {
			err = nil
		} else if err == nil {
			err = errors.New("relay: transport stopped unexpectedly")
		}

		cancel()
		transportDone <- err
	}()

	go func() {
		n.schedule(ctx, keys, w)
		w.err = <-transportDone
		close(w.done)
	}()

	return w, nil
}

func (n *Node) prepareWorker(ctx context.Context) ([]store.Key, error) {
	if checker, ok := n.cfg.Transport.(interface{ Check(context.Context) error }); ok {
		if err := checker.Check(ctx); err != nil {
			return nil, err
		}
	}

	keys, err := n.scan(ctx)
	if err != nil {
		return nil, err
	}

	return keys, ctx.Err()
}

// A running worker can claim an initial outbox in the submission
// transaction. Reserve queue capacity first so Submit never waits for
// transport. If the queue is busy the normal scheduler owns the delivery.
func (n *Node) submit(
	ctx context.Context,
	key store.Key,
	init func(int64) *runState,
	fn func(*runState, store.Transaction) error,
) error {
	w := n.worker.Load()
	if w == nil {
		return n.update(ctx, key, init, fn)
	}

	select {
	case <-w.done:
		return n.update(ctx, key, init, fn)
	default:
	}

	select {
	case w.pending <- struct{}{}:
		var batch []message
		err := n.transact(ctx, key, init, fn, &batch, n.cfg.Store.Update)
		if err != nil || len(batch) == 0 {
			<-w.pending
		} else {
			w.deliveries <- batch
		}

		return err
	default:
		return n.update(ctx, key, init, fn)
	}
}

func (n *Node) schedule(ctx context.Context, keys []store.Key, w *worker) {
	// Each reservation covers both the claim and its handlers. A worker
	// returns unused slots immediately and completed slots after commit.
	free := n.cfg.Concurrency
	released := make(chan int, free)
	var wg sync.WaitGroup
	var recovery sync.Mutex
	ticker := time.NewTicker(n.cfg.PollInterval)
	defer ticker.Stop()

	local := false
	var hints []store.Key

	if len(keys) == n.cfg.Concurrency*4 {
		n.notify()
	}

	for ctx.Err() == nil {
		// More slots may have been returned while Due was reading the
		// journal. Use all available capacity before splitting a new batch.
		for len(released) > 0 {
			free += <-released
		}

		for len(keys) > 0 && free > 0 && ctx.Err() == nil {
			// Split the currently available slots across runs in scan order.
			slots := max(1, free/len(keys))
			key := keys[0]
			keys = keys[1:]

			if !w.ready.begin(key, local) {
				continue
			}

			free -= slots
			wg.Add(1)
			go func() {
				defer wg.Done()

				if err := n.processClaim(ctx, key, slots, released, w); err != nil && ctx.Err() == nil {
					n.cfg.Logger.ErrorContext(
						ctx,
						"relay processing failed",
						"service",
						n.cfg.Service,
						"run",
						key.Run,
						"error",
						err,
					)
				}
			}()
		}

		var wake <-chan struct{}
		var ready <-chan store.Key

		if free > 0 {
			wake = n.wake
			ready = w.ready.keys
		}

		select {
		case batch := <-w.deliveries:
			// A parent may be waiting in the last handler slot. Publication
			// has its own bounded capacity, reserved before the submit commit.
			wg.Add(1)
			go func() {
				defer wg.Done()

				n.publishCommitted(ctx, batch)
				<-w.pending
			}()
		case slots := <-released:
			free += slots
		case key := <-ready:
			// Take only hints we can claim now. Leave any backlog in the
			// queue so the next periodic scan can refresh it.
			hints = append(hints[:0], key)

			for range min(free-1, len(ready)) {
				hints = append(hints, <-ready)
			}

			keys, local = hints, true
		case <-wake:
			local = false
			var err error
			keys, err = n.scan(ctx)
			if err != nil {
				keys = nil

				if ctx.Err() == nil {
					n.cfg.Logger.ErrorContext(ctx, "relay scan failed", "service", n.cfg.Service, "error", err)
				}
			} else if len(keys) == n.cfg.Concurrency*4 {
				n.notify()
			}
		case <-ctx.Done():
		case <-ticker.C:
			if free == 0 {
				w.ready.discardQueued()
			}

			n.notify()

			// A lost child delivery must remain retryable even if every
			// handler is waiting for a remote result.
			if free == 0 && n.hasWaiters() && recovery.TryLock() {
				wg.Add(1)
				go func() {
					defer wg.Done()
					defer recovery.Unlock()

					n.retryAwaited(ctx)
				}()
			}
		}
	}

	wg.Wait()
}

func (n *Node) hasWaiters() bool {
	n.waitMu.Lock()
	defer n.waitMu.Unlock()

	return len(n.waiters) > 0
}

// One fallback pass can send due envelopes, but cannot claim another
// handler. The journal still owns delivery deadlines and deduplication.
func (n *Node) retryAwaited(ctx context.Context) {
	keys, err := n.scan(ctx)
	if err != nil {
		if ctx.Err() == nil {
			n.cfg.Logger.ErrorContext(ctx, "relay scan failed", "service", n.cfg.Service, "error", err)
		}

		return
	}

	for _, key := range keys {
		n.waitMu.Lock()
		waiting := len(n.waiters[key]) != 0
		n.waitMu.Unlock()

		if !waiting {
			continue
		}

		if err := n.process(ctx, key, 0, nil); err != nil && ctx.Err() == nil {
			n.cfg.Logger.ErrorContext(
				ctx,
				"relay delivery failed",
				"service",
				n.cfg.Service,
				"run",
				key.Run,
				"error",
				err,
			)
		}
	}
}
