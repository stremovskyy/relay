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
	ticker := time.NewTicker(n.cfg.PollInterval)
	defer ticker.Stop()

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
			free -= slots
			wg.Add(1)
			go func() {
				defer wg.Done()

				if err := n.process(ctx, key, slots, released); err != nil && ctx.Err() == nil {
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
		var deliveries <-chan []message

		if free > 0 {
			wake = n.wake
			deliveries = w.deliveries
		}

		select {
		case batch := <-deliveries:
			<-w.pending
			free--
			wg.Add(1)
			go func() {
				defer wg.Done()

				n.publishCommitted(ctx, batch)
				released <- 1
			}()
		case slots := <-released:
			free += slots
		case <-wake:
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
			n.notify()
		}
	}

	wg.Wait()
}
