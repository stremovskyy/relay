package relay

import (
	"context"
	"errors"
	"testing"
	"time"
)

// Drive the timer explicitly so we can move the journal clock right up
// to expiry without depending on scheduler timing.
func takeLeaseGroup(t *testing.T, n *Node, tenant string, count int) *leaseGroup {
	t.Helper()

	n.leases.mu.Lock()
	defer n.leases.mu.Unlock()

	g := n.leases.pending[tenant]

	if g == nil || !g.timer.Stop() || len(g.active) != count {
		t.Fatalf("expected %d active leases for %q", count, tenant)
	}

	return g
}

func leaseWorker(t *testing.T) (*cluster, WorkflowClient[[]int, []int]) {
	t.Helper()
	c, flow := batchWorker(t, func(_ Call, i int) (int, error) { return i, nil })
	n := c.nodes[0]
	n.cfg.Lease = time.Minute
	n.cfg.AttemptTimeout = time.Minute

	return c, registered(t, n, flow)
}

func startLeases(
	t *testing.T,
	n *Node,
	client WorkflowClient[[]int, []int],
	tenant, name string,
	input ...int,
) ([]Call, uint64) {
	ctx := context.Background()
	t.Helper()
	run, err := client.ForTenant(tenant).WithKey(name).WithInput(input).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	key := n.key(run.Tenant, run.ID)
	tasks := claimWindow(t, n, key, 1)

	if len(tasks) != len(input) {
		t.Fatalf("claimed %d of %d tasks", len(tasks), len(input))
	}

	var calls []Call

	for _, a := range tasks {
		call, finish := n.beginCall(ctx, key, a)
		t.Cleanup(func() { finish(nil) })
		calls = append(calls, call)
	}

	row, err := n.cfg.Store.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}

	return calls, row.Revision
}

func TestLeaseBatchFencesEachAttemptIndependently(t *testing.T) {
	ctx := context.Background()
	c, client := leaseWorker(t)
	n := c.nodes[0]
	expired, old := startLeases(t, n, client, "t", "expired", 1)
	c.clock.Advance(n.cfg.Lease / 2)
	siblings, before := startLeases(t, n, client, "t", "siblings", 1, 2, 3)
	siblings[0].scope.token++
	other, independent := startLeases(t, n, client, "t", "other", 4)
	c.clock.Advance(n.cfg.Lease / 2)

	g := takeLeaseGroup(t, n, "t", 5)
	n.heartbeat("t", g)

	for _, call := range []Call{expired[0], siblings[0]} {
		if !errors.Is(call.Context().Err(), context.Canceled) {
			t.Fatal("stale attempt still active")
		}
	}

	check := func(call Call, revision uint64, until time.Time) {
		t.Helper()
		key := call.scope.key
		state, rev, err := n.readRun(ctx, key.Tenant, key.Run)
		if err != nil {
			t.Fatal(err)
		}

		task := state.Tasks[call.scope.task]

		if rev != revision || task.LeaseUntil != until.UnixMilli() || task.Phase != executing || task.Attempt != 1 {
			t.Fatalf("revision %d, task %+v", rev, task)
		}
	}

	now := c.clock.Now()
	check(expired[0], old, now)
	check(siblings[0], before+1, now.Add(n.cfg.Lease/2))

	for _, call := range siblings[1:] {
		check(call, before+1, now.Add(n.cfg.Lease))
	}

	check(other[0], independent+1, now.Add(n.cfg.Lease))

	for _, call := range []Call{siblings[1], siblings[2], other[0]} {
		if err := call.Context().Err(); err != nil {
			t.Fatal("lost a valid lease", err)
		}
	}
}

func TestLeaseBatchRollbackCancelsOnlyItsTenant(t *testing.T) {
	ctx := context.Background()
	c, client := leaseWorker(t)
	n := c.nodes[0]
	gate := &gatedResults{n.cfg.Store, make(chan int, 1), make(chan error, 1)}
	n.cfg.Store = gate
	first, _ := startLeases(t, n, client, "a", "first", 1)
	other, _ := startLeases(t, n, client, "b", "other", 2)
	second, _ := startLeases(t, n, client, "a", "second", 3)
	c.clock.Advance(time.Second)
	g := takeLeaseGroup(t, n, "a", 2)
	gate.release <- errors.New("commit failed")
	n.heartbeat("a", g)

	if len(gate.staged) != 1 || <-gate.staged != 2 {
		t.Fatal("expected one batch of two independent records")
	}

	for _, call := range []Call{first[0], other[0], second[0]} {
		key := call.scope.key

		if canceled := call.Context().Err() != nil; canceled != (key.Tenant == "a") {
			t.Fatalf("tenant %s: %v", key.Tenant, call.Context().Err())
		}

		state, _, err := n.readRun(ctx, key.Tenant, key.Run)
		if err != nil {
			t.Fatal(err)
		}

		if state.Tasks[call.scope.task].LeaseUntil != c.clock.Now().Add(n.cfg.Lease-time.Second).UnixMilli() {
			t.Fatal("renewal escaped rollback")
		}
	}
}

func TestLeaseBatchWaitsForInFlightWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	c, client := leaseWorker(t)
	n := c.nodes[0]
	gate := &gatedResults{n.cfg.Store, make(chan int, 1), make(chan error, 1)}
	n.cfg.Store = gate
	startLeases(t, n, client, "t", "first", 1)
	run, err := client.ForTenant("t").WithKey("finishing").WithInput([]int{2}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	key := n.key(run.Tenant, run.ID)
	result := n.execute(ctx, key, claimWindow(t, n, key, 1)[0])
	g := takeLeaseGroup(t, n, "t", 2)
	defer close(gate.release)

	go n.heartbeat("t", g)

	select {
	case <-gate.staged:
	case <-ctx.Done():
		t.Fatal("no renewal")
	}

	done := make(chan struct{})
	go func() {
		result.end(nil)
		close(done)
	}()

	// Once removed, the call cannot join the next heartbeat. Its current
	// write must still finish before we release the handler's scope.
	for {
		n.leases.mu.Lock()
		left := len(g.active)
		n.leases.mu.Unlock()

		if left == 1 {
			break
		}

		select {
		case <-ctx.Done():
			t.Fatal("completion blocked queue access")
		case <-time.After(time.Millisecond):
		}
	}

	select {
	case <-done:
		t.Fatal("finished before the store returned")
	default:
	}

	gate.release <- nil

	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("completion blocked after commit")
	}
}
