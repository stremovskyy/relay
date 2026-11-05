package relay

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stremovskyy/relay/store"
)

// Hold the initial read after the store releases its lock. A local commit
// can now complete while Wait still has an old revision in flight.
type heldRead struct {
	store.Store

	read    chan struct{}
	release chan struct{}
	reads   atomic.Int32
}

func (s *heldRead) Get(ctx context.Context, key store.Key) (store.Record, error) {
	row, err := s.Store.Get(ctx, key)
	s.reads.Add(1)

	select {
	case s.read <- struct{}{}:
	case <-ctx.Done():
		return store.Record{}, ctx.Err()
	}

	select {
	case <-s.release:
		return row, err
	case <-ctx.Done():
		return store.Record{}, ctx.Err()
	}
}

func TestWaitSharesCommittedResultAcrossRacingReaders(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c, w := batchWorker(t, func(_ Call, i int) (int, error) { return i * i, nil })
	n := c.nodes[0]
	run, err := registered(t, n, w).ForTenant("t").WithKey("k").WithInput([]int{4}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	const readers = 8
	j := &heldRead{Store: n.cfg.Store, read: make(chan struct{}, 2*readers), release: make(chan struct{})}
	n.cfg.Store = j
	done := make(chan error, readers)

	for range readers {
		go func() {
			v, err := run.Wait(ctx)

			if err == nil && !slices.Equal(v, []int{16}) {
				err = errors.New("wrong result")
			}

			done <- err
		}()
	}

	for range readers {
		select {
		case <-j.read:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	if err = n.Tick(ctx); err != nil {
		t.Fatal(err)
	}

	close(j.release)

	for range readers {
		if err = <-done; err != nil {
			t.Fatal(err)
		}
	}

	if j.reads.Load() != readers || len(n.waiters) != 0 {
		t.Fatalf("reads=%d pending keys=%d", j.reads.Load(), len(n.waiters))
	}
}

type rollbackStore struct {
	store.Store

	err error
}

func (s rollbackStore) Update(ctx context.Context, key store.Key, fn func(store.Transaction) error) error {
	return s.Store.Update(ctx, key, func(tx store.Transaction) error {
		if err := fn(tx); err != nil {
			return err
		}

		return s.err
	})
}

func TestWaitOnlyObservesCommittedResults(t *testing.T) {
	c, w := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]
	ctx := context.Background()
	run, err := registered(t, n, w).ForTenant("t").WithKey("k").WithInput([]int{1}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	key := n.key(run.Tenant, run.ID)
	ch, leave := n.subscribe(key)
	defer leave()

	journal := n.cfg.Store
	abort := errors.New("commit failed")
	n.cfg.Store = rollbackStore{journal, abort}

	if err = run.Cancel(ctx); !errors.Is(err, abort) {
		t.Fatal(err)
	}

	select {
	case snap := <-ch:
		t.Fatalf("published rolled back state %s", snap.State)
	default:
	}

	n.cfg.Store = journal

	if err = run.Cancel(ctx); err != nil {
		t.Fatal(err)
	}

	select {
	case snap := <-ch:
		if snap.State != Cancelled {
			t.Fatalf("state=%s", snap.State)
		}
	default:
		t.Fatal("missing committed cancellation")
	}

	_, err = run.Wait(ctx)
	var failure *RunError

	if !errors.As(err, &failure) || failure.State != Cancelled || failure.ID != run.ID {
		t.Fatal(err)
	}
}

func TestWaitCancellationAndOtherWriter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c, w := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]
	run, err := registered(t, n, w).ForTenant("t").WithKey("k").WithInput([]int{2}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	j := &heldRead{Store: n.cfg.Store, read: make(chan struct{}, 4), release: make(chan struct{})}
	client, err := NewClient(
		Config{Namespace: n.cfg.Namespace, Service: n.Service(), Store: j, Definitions: []Definition{w}},
	)
	if err != nil {
		t.Fatal(err)
	}

	reader := Get[[]int](client, run.Tenant, run.ID)
	short, stop := context.WithCancel(ctx)
	defer stop()

	done := make(chan error, 1)
	go func() { _, err := reader.Wait(short); done <- err }()

	select {
	case <-j.read:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	stop()

	if err = <-done; !errors.Is(err, context.Canceled) || len(client.waiters) != 0 {
		t.Fatalf("wait err=%v pending keys=%d", err, len(client.waiters))
	}

	go func() { _, err := reader.Wait(ctx); done <- err }()

	select {
	case <-j.read:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	if err = n.Tick(ctx); err != nil {
		t.Fatal(err)
	}

	close(j.release)

	if err = <-done; err != nil || j.reads.Load() != 3 {
		t.Fatalf("reads=%d err=%v", j.reads.Load(), err)
	}
}
