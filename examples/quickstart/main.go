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

	square := relay.NewOperation(mathService, "square", relay.Func(squareNumberHandler)).ReadOnly()
	sum := relay.NewOperation(mathService, "sum", relay.Func(addNumbersHandler)).ReadOnly()

	sumOfSquares := relay.Pipe[[]int, int]("sum-of-squares").
		Each(square).
		Then(sum).
		MustBuild()

	node, err := relay.NewNode(memory.Config("quickstart")).Service(mathService).Build()
	if err != nil {
		log.Fatal(err)
	}

	calculator, err := relay.Register(node, sumOfSquares)
	if err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	workerCtx, stopWorker := node.ServeAsync(ctx)

	numbers := []int{5, 12}
	run, err := calculator.ForTenant("demo").WithInput(numbers).Submit(workerCtx)
	if err != nil {
		log.Fatal(errors.Join(err, stopWorker()))
	}

	result, err := run.Wait(workerCtx)

	if err := errors.Join(err, stopWorker()); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("Sum of squares of %v = %d\n", numbers, result)
}
