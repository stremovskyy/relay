package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/distributed/contracts"
	"github.com/stremovskyy/relay/examples/distributed/worker"
)

func main() {
	if err := calculate(); err != nil {
		log.Fatal(err)
	}
}

func calculate() error {
	node, closeConnections, err := worker.Open(relay.NewService("caller"))
	if err != nil {
		return err
	}

	defer closeConnections()

	sumOfSquares := relay.Pipe[[]int, int]("sum-of-squares").
		Each(contracts.Square).
		Then(contracts.Sum).
		MustBuild()

	calculator, err := relay.Register(node, sumOfSquares)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := node.Start(ctx); err != nil {
		return err
	}

	defer node.Stop()

	numbers := []int{5, 12}
	run, err := calculator.ForTenant("demo").WithInput(numbers).Submit(ctx)
	if err != nil {
		return err
	}

	result, err := run.Wait(ctx)
	if err != nil {
		return err
	}

	fmt.Printf("Sum of squares of %v = %d\n", numbers, result)

	return nil
}
