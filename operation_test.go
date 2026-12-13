package relay

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/transport/memory"
)

func TestOnlyCallerKnowsThePlan(t *testing.T) {
	ctx := context.Background()
	square := NewOperation[int, int]("square", "square").ReadOnly()
	sum := NewOperation[[]int, int]("sum", "sum").ReadOnly()
	squares := NewService("square")
	sums := NewService("sum")
	calls := 0

	square.On(squares).BindFunc(func(i int) int { calls++; return i * i })
	var received []int
	sum.On(sums).BindFunc(func(items []int) int {
		received = items
		total := 0

		for _, v := range items {
			total += v
		}

		return total
	})
	c := newCluster(t, nil, NewService("caller"), squares, sums)
	caller := c.nodes[0]
	flow := Pipe[[]int, int]("private-workflow").Each(square).Then(sum).MustBuild()
	c.nodes[1].cfg.MaxFanout = 1 // The caller admits the collection.
	hash := []byte(flow.Definition().Hash)
	windows := map[string]bool{}
	c.bus.Filter(func(p memory.Packet) (int, error) {
		if bytes.Contains(p.Body, []byte("private-workflow")) ||
			bytes.Contains(p.Body, hash) {
			t.Fatal("workflow leaked onto the transport")
		}

		if p.Target != "caller" {
			receiver := c.nodes[1]

			if p.Target == "sum" {
				receiver = c.nodes[2]
			}

			m, err := receiver.unpack(p.Body)
			if err != nil {
				t.Fatal(err)
			}

			if m.Source != "caller" {
				t.Fatal("direct provider handoff")
			}

			if p.Target == "square" && m.Invoke != nil {
				windows[m.ID] = true

				if len(m.Invoke.Batch) > eachWindow {
					t.Fatal("unbounded dispatch")
				}
			}
		}

		return 2, nil
	})
	input := numberedItems(eachWindow*2 + 3)
	run, err := registered(t, caller, flow).ForTenant("t").WithInput(input).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if err := caller.Tick(ctx); err != nil {
		t.Fatal(err)
	}

	if _, err = c.bus.Drain(ctx, "square", c.nodes[1].Receive, 10); err != nil {
		t.Fatal(err)
	}

	// A replacement provider needs only the journal and the same operation.
	c.nodes[1], err = NewNode(c.nodes[1].cfg).Service(squares).Build()
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 2*len(input); i++ {
		c.bus.Reverse()
		c.pump(t, 1)
	}

	want := make([]int, len(input))

	for i, x := range input {
		want[i] = x * x
	}

	s, err := run.Snapshot(ctx)

	if err != nil || s.Authority != "caller" || s.State != Succeeded || calls != len(input) ||
		!slices.Equal(received, want) ||
		len(windows) != 3 {
		t.Fatalf(
			"state %s authority %s calls %d windows %d result %v err %v",
			s.State,
			s.Authority,
			calls,
			len(windows),
			received,
			err,
		)
	}

	for _, node := range c.nodes[1:] {
		local, _, err := node.readRun(ctx, run.Tenant, run.ID)

		if err != nil || local.Manifest != nil || local.Control != nil || local.Snapshot.Workflow != "" ||
			len(node.definitions) != 0 ||
			len(local.Outbox) != 0 {
			t.Fatalf("unexpected provider state on %s: %v", node.Service(), err)
		}
	}

	waitCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()

	if _, err := Get[int](c.nodes[1], run.Tenant, run.ID).Wait(waitCtx); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("waiting for a workflow result at a provider: %v", err)
	}

	// Reuse the very same providers in a different order.
	c.bus.Filter(nil)
	second := Pipe[[]int, int]("another").Then(sum).Then(square).MustBuild()
	r, err := registered(t, caller, second).ForTenant("t").WithInput([]int{2, 3}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 20)

	if got, err := r.Snapshot(ctx); err != nil || string(got.Result) != "25" {
		t.Fatal(got, err)
	}
}

func TestStopBeforeInvocationSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	work := NewOperation[int, int]("worker", "work").ReadOnly()
	finish := NewOperation[int, int]("caller", "finish").ReadOnly()
	flow := Pipe[int, int]("cancel").Then(work).Then(finish).MustBuild()
	worker := NewService("worker")
	caller := NewService("caller")

	work.On(worker).BindFunc(func(i int) int { t.Fatal("executed cancelled work"); return i })

	finish.On(caller).BindFunc(func(i int) int { t.Fatal("finalized cancelled run"); return i })
	c := newCluster(t, nil, caller, worker)
	origin := c.nodes[0]
	run, err := registered(t, origin, flow).ForTenant("t").WithInput(9).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if err = run.Cancel(ctx); err != nil {
		t.Fatal(err)
	}

	if err = origin.Tick(ctx); err != nil {
		t.Fatal(err)
	}

	c.bus.Reverse()

	if count, err := c.bus.Drain(ctx, "worker", c.nodes[1].Receive, 1); err != nil || count != 1 {
		t.Fatal(count, err)
	}

	stopped, _, err := c.nodes[1].readRun(ctx, run.Tenant, run.ID)

	if err != nil || !stopped.Stopping || len(stopped.Tasks) > 0 {
		t.Fatal("stop was not persisted before delivery", err)
	}

	c.nodes[1], err = NewNode(c.nodes[1].cfg).Service(worker).Build()
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 20)

	if s, err := run.Snapshot(ctx); err != nil || s.State != Cancelled {
		t.Fatal(s, err)
	}
}

func TestProviderVerifiesOperationAndCallerChecksReply(t *testing.T) {
	ctx := context.Background()
	op := NewOperation[int, int]("worker", "increment").ReadOnly()
	svc := NewService("worker")
	op.On(svc).BindFunc(func(i int) int { return i + 1 })
	flow := Pipe[int, int]("test").Then(op).MustBuild()
	c := newCluster(t, nil, NewService("caller"), svc)
	caller, worker := c.nodes[0], c.nodes[1]
	run, err := registered(t, caller, flow).ForTenant("t").WithInput(4).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	state, _, err := caller.readRun(ctx, run.Tenant, run.ID)
	if err != nil {
		t.Fatal(err)
	}

	step := flow.Definition().Result
	id := state.Tasks[step].Command
	command := state.Outbox[id].Message
	command.Invoke.Operation.OutputType = "other"
	wire, err := caller.pack(command)
	if err != nil {
		t.Fatal(err)
	}

	if err := worker.Receive(ctx, wire); !errors.Is(err, ErrUnsupported) {
		t.Fatal(err)
	}

	if _, _, err := worker.readRun(ctx, run.Tenant, run.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}

	forged := message{
		Namespace: "test",
		Protocol:  protocolVersion,
		Source:    "worker",
		Target:    "caller",
		Origin:    "caller",
		Run:       run.ID,
		Tenant:    run.Tenant,
		ID:        "worker:1",
		Kind:      "report",
		Reply:     "caller:other",
		Outcome:   &outcome{Node: step, Step: step, Phase: success, Output: []byte("99"), Revision: 2},
	}

	for _, src := range []string{"worker", "other"} {
		forged.Source = src
		forged.ID = src + ":1"

		if src == "other" {
			forged.Reply = id
		}

		wire, err := worker.pack(forged)
		if err != nil {
			t.Fatal(err)
		}

		if err = caller.Receive(ctx, wire); !errors.Is(err, ErrUnauthorized) {
			t.Fatal(err)
		}
	}

	c.pump(t, 12)

	if s, err := run.Snapshot(ctx); err != nil || string(s.Result) != "5" {
		t.Fatal(s, err)
	}
}

// Independent providers share the loaded window and its durable replies.
func TestRemoteEachSharesClaimsAndRetainsSentResults(t *testing.T) {
	ctx := context.Background()
	provider := NewService("provider")
	op := NewOperation[int, int](provider, "double").ReadOnly().BindFunc(func(i int) int { return 2 * i })
	c := newCluster(t, nil, NewService("caller"), provider)
	caller, first := c.nodes[0], c.nodes[1]
	second, err := NewNode(first.cfg).Service(provider).Build()
	if err != nil {
		t.Fatal(err)
	}

	flow := Pipe[[]int, []int]("share").Each(op).MustBuild()
	run, err := registered(t, caller, flow).ForTenant("t").WithInput([]int{1, 2, 3, 4}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, 1)
	key := first.key(run.Tenant, run.ID)
	claim := func(n *Node) []attempt {
		t.Helper()
		var tasks []attempt
		err := n.update(ctx, key, nil, func(s *runState, tx store.Transaction) error {
			now := tx.Now().UnixMilli()
			claimed, err := n.claimTasks(s, now, 2)
			tasks = reserveItems(s, now, 2, claimed)

			return err
		})

		if err != nil || len(tasks) != 2 {
			t.Fatalf("provider claimed %d items for two slots: %v", len(tasks), err)
		}

		return tasks
	}
	complete := func(n *Node, group []attempt) {
		t.Helper()
		var results []*taskResult

		for _, a := range group {
			results = append(results, n.execute(ctx, key, a))
		}

		if _, err := n.complete(ctx, key, results, false); err != nil {
			t.Fatal(err)
		}
	}
	left, right := claim(first), claim(second)
	complete(second, right)

	// The slow half keeps its lease. Flush partial progress at the deadline.
	c.clock.Advance(reportDelay)
	var sent []message
	err = second.update(ctx, key, nil, func(s *runState, tx store.Transaction) error {
		sent = second.claimMessages(s, tx.Now().UnixMilli())

		return nil
	})

	if err != nil || len(sent) != 1 || len(sent[0].Outcome.Children) != 4 {
		t.Fatalf("missing coalesced progress: %v %v", sent, err)
	}

	wire, err := second.pack(sent[0])
	if err != nil {
		t.Fatal(err)
	}

	// Simulate losing the first delivery. Its immutable retry must coexist
	// with the new successes, including after the provider restarts.
	complete(first, left)
	row, err := first.cfg.Store.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}

	state, err := second.decodeState(row)
	if err != nil {
		t.Fatal(err)
	}

	pending := state.Outbox[sent[0].ID]

	if pending == nil || len(state.Outbox) != 2 {
		t.Fatal("lost the in-flight report")
	}

	retry, err := second.pack(pending.Message)

	if err != nil || !bytes.Equal(wire, retry) {
		t.Fatal("changed the in-flight report")
	}

	c.clock.Advance(time.Second)
	c.nodes[1] = second
	c.pump(t, 8)
	view, err := run.Snapshot(ctx)

	if err != nil || view.State != Succeeded || string(view.Result) != "[2,4,6,8]" {
		t.Fatalf("lost ordered results: %+v %v", view, err)
	}

	for _, st := range view.Steps {
		if st.Attempt > 1 {
			t.Fatal("delivery retried a handler")
		}
	}
}

func TestReadOnlyReplyAcknowledgesInvocation(t *testing.T) {
	for _, drop := range []bool{false, true} {
		ctx := context.Background()
		svc := NewService("worker")
		calls := 0
		op := NewOperation[int, int](svc, "double").ReadOnly().BindFunc(func(i int) int {
			calls++

			return i * 2
		})
		c := newCluster(t, nil, NewService("caller"), svc)
		caller, provider := c.nodes[0], c.nodes[1]
		provider.worker.Store(&worker{})
		flow := Pipe[int, int]("test").Then(op).MustBuild()
		run, err := registered(t, caller, flow).ForTenant("t").WithInput(4).Submit(ctx)
		if err != nil {
			t.Fatal(err)
		}

		deliver := func(n *Node) {
			t.Helper()

			if count, err := c.bus.Drain(ctx, n.Service(), n.Receive, 1); err != nil || count != 1 {
				t.Fatalf("delivery to %s: %d, %v", n.Service(), count, err)
			}
		}

		if err := caller.Tick(ctx); err != nil {
			t.Fatal(err)
		}

		deliver(provider)

		if c.bus.Pending() != 0 {
			t.Fatal("unexpected separate invocation acknowledgement")
		}

		if err := provider.Tick(ctx); err != nil {
			t.Fatal(err)
		}

		if drop {
			// Lose the report. A duplicate invocation must still elicit an ACK.
			if count, err := c.bus.Drain(ctx, caller.Service(), func(context.Context, []byte) error { return nil }, 1); err != nil ||
				count != 1 {
				t.Fatal(count, err)
			}

			c.clock.Advance(time.Second)

			if err := caller.Tick(ctx); err != nil {
				t.Fatal(err)
			}

			deliver(provider)
		}

		deliver(caller)
		state, _, err := caller.readRun(ctx, run.Tenant, run.ID)

		if err != nil || len(state.Outbox) != 0 {
			t.Fatalf("invocation still pending after acknowledgement, dropped report=%v: %v", drop, err)
		}

		c.pump(t, 6)
		view, err := run.Snapshot(ctx)

		if err != nil || view.State != Succeeded || string(view.Result) != "8" || calls != 1 {
			t.Fatalf("dropped report=%v, calls=%d, result=%+v, err=%v", drop, calls, view, err)
		}
	}
}

func TestPublishOnlyAfterCommit(t *testing.T) {
	ctx := context.Background()
	c := newCluster(t, nil, NewService("provider"))
	n := c.nodes[0]
	key := n.key("tenant", digest([]byte("run")))
	// Drive delivery deterministically without a background scheduler.
	n.worker.Store(&worker{})
	create := func(now int64) *runState { return newState(key.Run, key.Tenant, "caller", now) }
	failed := errors.New("rollback")

	if err := n.updateAndPublish(ctx, key, create, func(s *runState, tx store.Transaction) error {
		n.enqueue(s, "caller", "report", tx.Now().UnixMilli(), nil)

		return failed
	}); !errors.Is(err, failed) || c.bus.Pending() != 0 {
		t.Fatal("published rolled-back state", err)
	}

	var lost []byte
	c.bus.Filter(func(p memory.Packet) (int, error) {
		row, err := n.cfg.Store.Get(ctx, key)

		if err != nil || row.Revision != 1 {
			t.Fatal("publish preceded durable claim")
		}

		lost = p.Body

		return 0, errors.New("broker offline")
	})

	if err := n.updateAndPublish(ctx, key, create, func(s *runState, tx store.Transaction) error {
		n.enqueue(s, "caller", "report", tx.Now().UnixMilli(), nil)

		return nil
	}); err != nil || len(lost) == 0 {
		t.Fatal("committed result should not fail on delivery", err)
	}

	c.bus.Filter(nil)
	c.clock.Advance(time.Second)

	if err := n.Tick(ctx); err != nil {
		t.Fatal(err)
	}

	deliveries, err := c.bus.Drain(ctx, "caller", func(_ context.Context, body []byte) error {
		if !bytes.Equal(body, lost) {
			t.Fatal("outbox retry changed the committed message")
		}

		return nil
	}, 2)

	if err != nil || deliveries != 1 {
		t.Fatalf("retry count %d: %v", deliveries, err)
	}
}

func TestParentCanWaitWithOneSlotAndLostChildDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	var child WorkflowClient[int, int]
	var parents, children atomic.Int32
	caller := NewService("parent")
	provider := NewService("child")
	square := NewOperation[int, int]("child", "square").ReadOnly()

	square.On(provider).BindFunc(func(i int) int { children.Add(1); return i * i })
	nested := NewOperation[int, int](caller, "nested").ReadOnly().Bind(func(call Call, input int) (int, error) {
		parents.Add(1)
		r, err := child.ForTenant(call.Tenant()).
			WithKey(call.OperationKey("square")).
			WithInput(input).
			Submit(call.Context())
		if err != nil {
			return 0, err
		}

		return r.Wait(call.Context())
	})
	cluster := newCluster(t, nil, caller, provider)
	parent := cluster.nodes[0]
	parent.cfg.Concurrency = 1
	parent.cfg.PollInterval = 5 * time.Millisecond
	child = registered(t, parent, Pipe[int, int]("square").Then(square).MustBuild())
	client := registered(t, parent, Pipe[int, int]("parent").Then(nested).MustBuild()).ForTenant("t")
	var dropped atomic.Bool
	cluster.bus.Filter(func(p memory.Packet) (int, error) {
		if p.Target == "child" && dropped.CompareAndSwap(false, true) {
			// The first publish succeeded at the sender, but no ACK will arrive.
			cluster.clock.Advance(20 * time.Millisecond)

			return 0, nil
		}

		return 1, nil
	})

	for _, n := range cluster.nodes {
		if err := n.Start(ctx); err != nil {
			t.Fatal(err)
		}

		defer n.Stop()
	}

	r, err := client.WithInput(7).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if v, err := r.Wait(ctx); err != nil || v != 49 || !dropped.Load() || parents.Load() != 1 || children.Load() != 1 {
		t.Fatalf(
			"result %v parents %d children %d dropped %v: %v",
			v,
			parents.Load(),
			children.Load(),
			dropped.Load(),
			err,
		)
	}
}
