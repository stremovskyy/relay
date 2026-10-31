package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/adapters/memory"
)

// Define handlers for the math service. These handlers will be registered with the relay service and can be invoked by clients.
func squareNumberHandler(n int) int {
	return n * n
}

func addNumbersHandler(numbers []int) int {
	total := 0

	for _, n := range numbers {
		total += n
	}

	return total
}

// End of handlers

func main() {
	mathService := relay.NewService("math")

	square := relay.NewOperation[int, int](mathService, "square").
		Bind(relay.Func(squareNumberHandler)).
		ReadOnly()

	sum := relay.NewOperation[[]int, int](mathService, "sum").
		Bind(relay.Func(addNumbersHandler)).
		ReadOnly()

	sumOfSquares := relay.Pipe[[]int, int]("sum-of-squares").
		Each(square).
		Then(sum).
		MustBuild()

	node, err := relay.NewNode(memory.Config("quickstart", sumOfSquares), mathService)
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
