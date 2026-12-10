package relay

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/stremovskyy/relay/store"
)

// Hold the return from the store, after the callbacks have populated their
// snapshots and outboxes. On failure none of the records become visible.
type gatedResults struct {
	store.Store

	staged  chan int
	release chan error
}

func (s *gatedResults) UpdateBatch(ctx context.Context, changes []store.Change) error {
	s.staged <- len(changes)
	err := <-s.release
	if err != nil {
		for _, change := range changes {
			_ = s.Update(ctx, change.Key, func(tx store.Transaction) error {
				if e := change.Apply(tx); e != nil {
					return e
				}

				return err
			})
		}

		return err
	}

	return s.Store.(store.BatchUpdater).UpdateBatch(ctx, changes)
}

func TestCommitReportsBeforeAcknowledging(t *testing.T) {
	ctx := context.Background()
	op := NewOperation[int, int]("provider", "double").ReadOnly()
	flow := Pipe[int, int]("batch").Then(op).MustBuild()
	c := newCluster(t, nil, NewService("caller"), NewService("provider"))
	caller, provider := c.nodes[0], c.nodes[1]
	client := registered(t, caller, flow)
	var reports [][]byte
	var waits []<-chan Snapshot

	for i := range maxResultBatch {
		run, err := client.ForTenant("tenant").WithKey(strconv.Itoa(i)).WithInput(4).Submit(ctx)
		if err != nil {
			t.Fatal(err)
		}

		state, _, err := caller.readRun(ctx, run.Tenant, run.ID)
		if err != nil {
			t.Fatal(err)
		}

		step := flow.Definition().Result
		report := message{
			Namespace: "test", Protocol: protocolVersion, Source: provider.Service(), Target: caller.Service(),
			Origin: caller.Service(), Run: run.ID, Tenant: run.Tenant, ID: "provider:1", Kind: "report",
			Reply:   state.Tasks[step].Command,
			Outcome: &outcome{Node: step, Step: step, Phase: success, Output: []byte("8"), Revision: 2},
		}
		wire, err := provider.pack(report)
		if err != nil {
			t.Fatal(err)
		}

		reports = append(reports, wire)
		ready, cancel := caller.subscribe(caller.key(run.Tenant, run.ID))
		t.Cleanup(cancel)
		waits = append(waits, ready)
	}

	gate := &gatedResults{caller.cfg.Store, make(chan int, 1), make(chan error, 1)}
	caller.cfg.Store = gate
	caller.cfg.ResultBatchDelay = 200 * time.Millisecond
	caller.worker.Store(&worker{})
	failed := errors.New("commit failed")

	for _, fail := range []error{failed, nil} {
		done := make(chan error, len(reports))

		for _, body := range reports {
			go func() { done <- caller.Receive(ctx, body) }()
		}

		select {
		case count := <-gate.staged:
			if count != len(reports) {
				t.Fatalf("only %d reports joined the batch", count)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("no shared commit")
		}

		if len(done) != 0 || c.bus.Pending() != 0 {
			t.Fatal("acknowledged an uncommitted report")
		}

		gate.release <- fail

		for range reports {
			if err := <-done; !errors.Is(err, fail) {
				t.Fatalf("receive: %v, want %v", err, fail)
			}
		}

		if fail != nil {
			if c.bus.Pending() != 0 {
				t.Fatal("acknowledged rollback")
			}

			for _, ready := range waits {
				if len(ready) != 0 {
					t.Fatal("waiter observed rollback")
				}
			}

			continue
		}

		if c.bus.Pending() != len(reports) {
			t.Fatal("missing acknowledgements", c.bus.Pending())
		}

		for _, ready := range waits {
			select {
			case s := <-ready:
				if s.State != Succeeded || string(s.Result) != "8" {
					t.Fatal(s)
				}
			default:
				t.Fatal("missing committed result")
			}
		}
	}
}

func TestWorkerBatchesIndependentRuns(t *testing.T) {
	svc := NewService("worker")
	op := NewOperation[int, int](svc, "double").ReadOnly().BindFunc(func(i int) int { return i * 2 })
	c := newCluster(t, nil, svc)
	n := c.nodes[0]
	gate := &gatedResults{n.cfg.Store, make(chan int, 1), make(chan error, 1)}
	n.cfg.Store = gate
	n.cfg.ResultBatchDelay = 200 * time.Millisecond
	client := registered(t, n, Pipe[int, int]("double").Then(op).MustBuild())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var runs []Run[int]

	for i := range maxResultBatch {
		run, err := client.ForTenant("tenant").WithKey(strconv.Itoa(i)).WithInput(i).Submit(ctx)
		if err != nil {
			t.Fatal(err)
		}

		runs = append(runs, run)
	}

	if err := n.Start(ctx); err != nil {
		t.Fatal(err)
	}

	defer n.Stop()
	defer close(gate.release)

	select {
	case count := <-gate.staged:
		if count != len(runs) {
			t.Fatalf("batched %d of %d", count, len(runs))
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	gate.release <- nil

	for i, run := range runs {
		if result, err := run.Wait(ctx); err != nil || result != 2*i {
			t.Fatal(result, err)
		}
	}
}
