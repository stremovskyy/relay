package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/store/memory"
	queue "github.com/stremovskyy/relay/transport/memory"
)

var (
	square = relay.Op[int, int]("math", "square", "v1", relay.ReadOnly())
	sum    = relay.Op[[]int, int]("math", "sum", "v1", relay.ReadOnly())
)

var sumOfSquares = relay.MustDefine(
	"sum-of-squares",
	"v1",
	func(b *relay.Builder, numbers relay.Ref[[]int]) relay.Plan[int] {
		squares := relay.Each(b, square, numbers)

		return relay.Plan[int]{Result: relay.CallTask(b, sum, squares)}
	},
)

func main() {
	mathService := relay.NewService(
		"math",
		relay.Bind(square, squareNumber),
		relay.Bind(sum, addNumbers),
	)

	node, err := relay.NewNode(relay.Config{
		Namespace:         "quickstart",
		Store:             memory.New(),
		Transport:         queue.New(),
		UnsafeDevelopment: true, // Only for this isolated, in-memory example.
		Definitions:       []relay.Definition{sumOfSquares},
	}, mathService)
	if err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	numbers := []int{5, 12}
	run, err := sumOfSquares.On(node).ForTenant("demo").SubmitNew(ctx, numbers)
	if err != nil {
		log.Fatal(err)
	}

	workerCtx, stopWorker := node.ServeAsync(ctx)
	result, err := run.Wait(workerCtx)

	if err := errors.Join(err, stopWorker()); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("Sum of squares of %v = %d\n", numbers, result)
}

func squareNumber(_ relay.Call, n int) (int, error) {
	return n * n, nil
}

func addNumbers(_ relay.Call, numbers []int) (int, error) {
	total := 0

	for _, n := range numbers {
		total += n
	}

	return total, nil
}
