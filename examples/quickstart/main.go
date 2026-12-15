package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/adapters/memory"
)

func main() {
	if err := calculate(); err != nil {
		log.Fatal(err)
	}
}

func calculate() error {
	mathService := relay.NewService("math")

	square := relay.NewOperation(mathService, "square", relay.Func(squareNumber)).ReadOnly()
	sum := relay.NewOperation(mathService, "sum", relay.Func(addNumbers)).ReadOnly()

	sumOfSquares := relay.Pipe[[]int, int]("sum-of-squares").
		Each(square).
		Then(sum).
		MustBuild()

	node, err := relay.NewNode(memory.Config("quickstart")).Service(mathService).Build()
	if err != nil {
		return err
	}

	calculator, err := relay.Register(node, sumOfSquares)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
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
