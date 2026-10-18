package relay_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/store/memory"
	queue "github.com/stremovskyy/relay/transport/memory"
)

// Run from the repository root with go test -v quickstart_test.go.
func TestQuickstart(t *testing.T) {
	square := relay.Op[int, int]("math", "square", "v1", relay.ReadOnly())
	sum := relay.Op[[]int, int]("math", "sum", "v1", relay.ReadOnly())

	flow := relay.MustDefine("sum-of-squares", "v1", func(b *relay.Builder, numbers relay.Ref[[]int]) relay.Plan[int] {
		squares := relay.Each(b, square, numbers)
		total := relay.CallTask(b, sum, squares)

		return relay.Plan[int]{Result: total}
	})

	numbers := []int{3, 4}
	var squareCalls atomic.Int32
	service := relay.NewService(
		"math",
		relay.Bind(square, func(_ relay.Call, n int) (int, error) {
			squareCalls.Add(1)

			return n * n, nil
		}),
		relay.Bind(sum, func(call relay.Call, squares []int) (int, error) {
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
		}),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	node, err := relay.NewNode(relay.Config{
		Namespace:         "test",
		Store:             memory.New(),
		Transport:         queue.New(),
		UnsafeDevelopment: true,
		Definitions:       []relay.Definition{flow},
	}, service)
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
