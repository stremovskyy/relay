package relay_test

import (
	"context"
	"errors"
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
	square := relay.NewOperation(service, "square", relay.Func(func(n int) int {
		squareCalls.Add(1)

		return n * n
	})).ReadOnly()
	sum := relay.NewOperation(service, "sum", func(call relay.Call, squares []int) (int, error) {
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
	}).ReadOnly()

	flow := relay.Pipe[[]int, int]("sum-of-squares").Each(square).Then(sum).MustBuild()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	node, err := relay.NewNode(memory.Config("test")).Service(service).Build()
	if err != nil {
		t.Fatal(err)
	}

	calculator, err := relay.Register(node, flow)
	if err != nil {
		t.Fatal(err)
	}

	workerCtx, stopWorker := node.ServeAsync(ctx)
	run, err := calculator.ForTenant("demo").WithKey("calculation-1").WithInput(numbers).Submit(workerCtx)
	if err != nil {
		t.Fatal(errors.Join(err, stopWorker()))
	}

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
