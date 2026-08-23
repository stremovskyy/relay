package relay_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/store/memory"
	queue "github.com/stremovskyy/relay/transport/memory"
)

// Run from the repository root with go test -v quickstart_test.go.
func TestQuickstart(t *testing.T) {
	price := relay.Op[int, int]("orders", "price", "v1", relay.ReadOnly())
	render := relay.Op[int, string]("orders", "render", "v1", relay.ReadOnly())

	quote := relay.MustDefine("quote", "v1", func(b *relay.Builder, quantity relay.Ref[int]) relay.Plan[string] {
		total := relay.CallTask(b, price, quantity)
		text := relay.CallTask(b, render, total)

		return relay.Plan[string]{Result: text}
	})

	orders := relay.Provide(
		"orders",
		relay.Bind(price, func(_ relay.Call, quantity int) (int, error) {
			t.Logf("Pricing %d items at $10 each", quantity)

			return quantity * 10, nil
		}),
		relay.Bind(render, func(call relay.Call, total int) (string, error) {
			if call.Attempt() == 1 {
				t.Log("Template busy. Retry just this step.")

				return "", relay.Retry("template_busy", time.Millisecond)
			}

			return fmt.Sprintf("Total $%d", total), nil
		}),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	node := testWorker(t, ctx, quote, orders)
	key := relay.Key{Tenant: "shop", Value: "order-42"}
	run, err := relay.Start(ctx, node, quote, key, 3)
	if err != nil {
		t.Fatal(err)
	}

	result, err := run.Wait(ctx)

	if err != nil || result != "Total $30" {
		t.Fatal(result, err)
	}

	t.Log(result)

	snapshot, err := run.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}

	steps := quote.Definition().Nodes
	priced := snapshot.Steps[steps[0].ID].Attempt
	rendered := snapshot.Steps[steps[1].ID].Attempt
	t.Logf("Attempts recorded in the journal: price=%d render=%d", priced, rendered)

	if priced != 1 || rendered != 2 {
		t.Fatal("expected only rendering to retry")
	}
}

// The in-memory journal and queue are only for this test.
func testWorker(t *testing.T, ctx context.Context, flow relay.Definition, service relay.Service) *relay.Node {
	t.Helper()
	node, err := relay.New(relay.Config{
		Namespace:         "test",
		Service:           service.Name,
		Store:             memory.New(),
		Transport:         queue.New(),
		UnsafeDevelopment: true,
		Definitions:       []relay.Definition{flow},
	}, service)
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- node.Serve(ctx) }()
	t.Cleanup(func() {
		if err := <-done; err != nil {
			t.Error(err)
		}
	})

	return node
}
