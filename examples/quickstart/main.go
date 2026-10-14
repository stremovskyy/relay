// Quickstart squares two numbers independently, then adds the saved results.
package main

import (
	"context"
	"flag"
	"fmt"
	"math"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/internal/local"
	"github.com/stremovskyy/relay/examples/quickstart/contracts"
)

var (
	a = flag.Int64("a", 3, "first integer")
	b = flag.Int64("b", 4, "second integer")
)

func main() {
	local.Parse()

	local.RunOnce(
		"quickstart", contracts.SumOfSquares, calculate,
		relay.Provide("squares", relay.Bind(contracts.Square, square)),
		relay.Provide("totals", relay.Bind(contracts.Sum, sum)),
	)
}

func calculate(ctx context.Context, node *relay.Node, key relay.Key) error {
	numbers := []int64{*a, *b}
	run, err := relay.Start(ctx, node, contracts.SumOfSquares, key, numbers)
	if err != nil {
		return err
	}

	result, err := run.Wait(ctx)
	if err != nil {
		return err
	}

	return local.Print(ctx, run, fmt.Sprintf("square %v -> %v\nsum %v -> %d",
		numbers, result.Squares, result.Squares, result.Total))
}

func square(_ relay.Call, n int64) (int64, error) {
	// Two squares in this range always fit in a signed 64-bit sum.
	if n < -math.MaxInt32 || n > math.MaxInt32 {
		return 0, relay.Reject("number_out_of_range")
	}

	return n * n, nil
}

func sum(_ relay.Call, squares []int64) (contracts.Result, error) {
	var total int64

	for _, value := range squares {
		if value > math.MaxInt64-total {
			return contracts.Result{}, relay.Reject("sum_overflow")
		}

		total += value
	}

	return contracts.Result{Squares: squares, Total: total}, nil
}
