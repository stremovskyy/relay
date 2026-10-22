package relay_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/adapters/memory"
)

// Run from the repository root with go test -v quickstart_test.go.
func TestQuickstart(t *testing.T) {
	numbers := []int{3, 4}
	var squareCalls atomic.Int32
	service := relay.NewService("math")
	square := relay.Pure(&service, "square", "v1", func(n int) int {
		squareCalls.Add(1)

		return n * n
	})
	sum := relay.Handle(&service, "sum", "v1", func(call relay.Call, squares []int) (int, error) {
		if call.Attempt() == 1 {
			t.Logf("square %v -> %v", numbers, squares)
			t.Log("sum failed, retrying only sum")

			return 0, relay.Retry("busy", time.Millisecond)
		}

		total := 0

		for _, value := range squares {
			total += value
		}

		t.Logf("sum %v -> %d", squares, total)

		return total, nil
	}, relay.ReadOnly())

	flow := relay.Pipe[[]int, int]("sum-of-squares", "v1").Each(square).Then(sum).MustBuild()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	node, err := relay.NewNode(memory.Config("test", flow), service)
	if err != nil {
		t.Fatal(err)
	}

	run, err := flow.On(node).ForTenant("demo").Submit(ctx, "calculation-1", numbers)
	if err != nil {
		t.Fatal(err)
	}

	workerCtx, stopWorker := node.ServeAsync(ctx)
	result, err := run.Wait(workerCtx)
	if err := stopWorker(); err != nil {
		t.Fatal(err)
	}

	if err != nil || result != 25 {
		t.Fatal(result, err)
	}

	snapshot, err := run.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}

	sumAttempts := snapshot.Steps[flow.Definition().Result].Attempt

	if squareCalls.Load() != 2 || sumAttempts != 2 {
		t.Fatalf("expected two squares and one retry of sum, got square=%d sum=%d", squareCalls.Load(), sumAttempts)
	}
}
