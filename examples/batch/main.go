// Each runs a step for every input and preserves the input order.
package main

import (
	"context"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/internal/local"
)

var (
	square   = relay.Op[int, int]("calculator", "square", "v1", relay.ReadOnly())
	workflow = relay.MustDefine("batch", "v1", func(b *relay.Builder, in relay.Ref[[]int]) relay.Plan[[]int] {
		return relay.Plan[[]int]{Result: relay.Each(b, square, in)}
	})
)

func main() {
	local.Parse()

	local.RunOnce("batch", workflow, calculate, relay.Provide("calculator", relay.Bind(square, squareNumber)))
}

func squareNumber(call relay.Call, n int) (int, error) {
	// Only the third item needs a second attempt.
	if n == 3 && call.Attempt() == 1 {
		return 0, relay.Retry("calculator_busy", 100*time.Millisecond)
	}

	return n * n, nil
}

func calculate(ctx context.Context, node *relay.Node, key relay.Key) error {
	run, err := relay.Start(ctx, node, workflow, key, []int{4, 1, 3, 2})
	if err != nil {
		return err
	}

	squares, err := run.Wait(ctx)
	if err != nil {
		return err
	}

	return local.Print(ctx, run, squares)
}
