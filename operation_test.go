package relay

import (
	"bytes"
	"context"
	"errors"
	"slices"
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
