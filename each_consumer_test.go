package relay

import (
	"bytes"
	"context"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stremovskyy/relay/store/memory"
	bus "github.com/stremovskyy/relay/transport/memory"
)

func TestEachConsumerResumeFromPages(t *testing.T) {
	ctx := context.Background()
	values := numberedItems(eachWindow*2 + 1)
	svc := NewService("local")
	item := NewOperation[int, int](svc, "item").ReadOnly().BindFunc(func(i int) int { return i })
	collect := NewOperation[[]int, int](svc, "collect").ReadOnly().Bind(func(c Call, in []int) (int, error) {
		if !slices.Equal(in, values) {
			t.Errorf("wrong input on attempt %d", c.Attempt())
		}

		if c.Attempt() == 1 {
			return 0, Attention("paused")
		}

		return len(in), nil
	})
	flow := Pipe[[]int, int]("consume").Each(item).Then(collect).MustBuild()
	c := newCluster(t, nil, svc)
	node := c.nodes[0]
	r, err := registered(t, node, flow).ForTenant("tenant").WithInput(values).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	c.pump(t, len(values)+2)
	state, _, err := node.readRun(ctx, r.Tenant, r.ID)
	if err != nil {
		t.Fatal(err)
	}

	group := state.Tasks[flow.Definition().Nodes[0].ID]
	consumer := state.Tasks[flow.Definition().Result]

	if consumer.Phase != attention || !group.Pages.OutputInPages || len(group.Output)+len(consumer.Input) != 0 {
		t.Fatal("expected paused consumer backed by history", consumer.Phase)
	}

	if err := node.Resume(ctx, r.Tenant, r.ID, consumer.ID); err != nil {
		t.Fatal(err)
	}

	c.pump(t, 5)
	got, err := r.Wait(ctx)

	if err != nil || got != len(values) {
		t.Fatal(got, err)
	}
}

// BenchmarkEachConsumer isolates the journal from network and handler cost.
// The 256 results have the size and entropy of 65,536 3D float64 vectors.
func BenchmarkEachConsumer(b *testing.B) {
	ctx := context.Background()
	values := numberedItems(256)
	data := make([][]byte, len(values))
	random := rand.NewChaCha8([32]byte{})

	for i := range data {
		data[i] = make([]byte, 6<<10)
		random.Read(data[i])
	}

	service := NewService("worker")
	item := NewOperation[int, []byte](service, "item").ReadOnly().BindFunc(func(i int) []byte { return data[i] })
	join := NewOperation[[][]byte, int](service, "join").ReadOnly().BindFunc(func(parts [][]byte) int {
		for i, part := range parts {
			if !bytes.Equal(part, data[i]) {
				return -1
			}
		}

		return len(parts)
	})
	flow := Pipe[[]int, int]("batch").Each(item).Then(join).MustBuild()
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		db := memory.New()
		node, err := NewNode(
			Config{Namespace: "bench", Store: db, Transport: bus.New(), UnsafeDevelopment: true, Concurrency: 8},
		).Service(service).
			Build()
		if err != nil {
			b.Fatal(err)
		}

		run, err := registered(b, node, flow).ForTenant("t").WithInput(values).Submit(ctx)
		if err != nil {
			b.Fatal(err)
		}

		for round := 0; round < 64; round++ {
			if err = node.process(ctx, node.key(run.Tenant, run.ID), 8, make(chan int, 8)); err != nil {
				b.Fatal(err)
			}

			status, err := run.Status(ctx)
			if err != nil {
				b.Fatal(err)
			}

			if status.State.Terminal() {
				break
			}

			if round == 63 {
				b.Fatal(status)
			}
		}

		got, err := run.Wait(ctx)

		if err != nil || got != len(values) {
			b.Fatal(got, err)
		}

		record, err := db.Get(ctx, node.key(run.Tenant, run.ID))
		if err != nil {
			b.Fatal(err)
		}

		b.ReportMetric(float64(len(record.Data)), "root-B/op")
	}
}

func TestPartProgressDeadline(t *testing.T) {
	ctx := context.Background()
	c, run, step := splitFlow(t, 32, func(_ Call, i int) (int, error) { return i, nil })
	c.pump(t, 1)
	worker := c.nodes[1]
	key := worker.key(run.Tenant, run.ID)
	now := c.clock.Now().UnixMilli()
	deadline := now + 8*reportDelay.Milliseconds()

	for i := 1; i <= 8; i++ {
		if err := worker.process(ctx, key, 1, nil); err != nil {
			t.Fatal(err)
		}

		row, err := worker.cfg.Store.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}

		state, err := worker.decodeState(row)
		if err != nil {
			t.Fatal(err)
		}

		out := state.pendingReport(state.Tasks[step].Command)

		if i == 8 {
			deadline = c.clock.Now().UnixMilli()
		}

		if out == nil || out.NextAt != deadline || len(out.Message.Outcome.Children) != i {
			t.Fatalf("item %d: expected %d results due at %d, got %+v", i, i, deadline, out)
		}

		c.clock.Advance(reportDelay)
	}
}
