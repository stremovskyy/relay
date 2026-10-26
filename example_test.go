package relay_test

import (
	"fmt"

	"github.com/stremovskyy/relay"
)

func ExamplePipe() {
	service := relay.NewService("math")
	square := relay.NewOperation(service, "square", relay.Func(func(n int) int { return n * n })).ReadOnly()
	sum := relay.NewOperation(service, "sum", relay.Func(func(numbers []int) int {
		total := 0

		for _, n := range numbers {
			total += n
		}

		return total
	})).ReadOnly()

	flow, err := relay.Pipe[[]int, int]("sum-of-squares").Each(square).Then(sum).Build()
	if err != nil {
		panic(err)
	}

	// Inspecting the plan does not invoke the handler.
	fmt.Println(flow.Definition().Result)
	// Output: math/sum@v1#1
}
