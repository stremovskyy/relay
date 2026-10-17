package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/store/memory"
	queue "github.com/stremovskyy/relay/transport/memory"
)

// Define the operations that will be used in the flow.
var square = relay.Op[int, int]("math", "square", "v1", relay.ReadOnly())
var sum = relay.Op[[]int, int]("math", "sum", "v1", relay.ReadOnly())

// Define the flow that describes how to compute the sum of squares.
var flow = relay.MustDefine("sum-of-squares", "v1", func(b *relay.Builder, input relay.Ref[[]int]) relay.Plan[int] {
	squares := relay.Each(b, square, input)
	total := relay.CallTask(b, sum, squares)

	return relay.Plan[int]{Result: total}
})

func main() {
	numbers := []int{5, 12}

	mathService := relay.Provide(
		"math",
		relay.Bind(square, func(_ relay.Call, n int) (int, error) {
			return n * n, nil
		}),
		relay.Bind(sum, func(_ relay.Call, squares []int) (int, error) {
			total := 0

			for _, n := range squares {
				total += n
			}

			return total, nil
		}),
	)

	node, err := relay.New(relay.Config{
		Namespace:         "quickstart",
		Service:           mathService.Name,
		Store:             memory.New(),
		Transport:         queue.New(),
		UnsafeDevelopment: true, // Only for this isolated, in-memory example.
		Definitions:       []relay.Definition{flow},
	}, mathService,
	)
	if err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	key := relay.Key{Tenant: "demo", Value: "calculation-1"}
	run, err := relay.Start(ctx, node, flow, key, numbers)
	if err != nil {
		log.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- node.Serve(ctx) }()

	result, err := run.Wait(ctx)
	cancel()

	if workerErr := <-done; workerErr != nil {
		log.Fatal(workerErr)
	}

	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf("Sum of squares of %v = %d\n", numbers, result)
}
