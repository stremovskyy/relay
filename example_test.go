package relay_test

import (
	"fmt"

	"github.com/stremovskyy/relay"
)

func ExamplePipe() {
	service := relay.NewService("math")
	square := relay.Pure(service, "square", func(n int) int { return n * n })
	sum := relay.Pure(service, "sum", func(numbers []int) int {
		total := 0

		for _, n := range numbers {
			total += n
		}

		return total
	})

	flow, err := relay.Pipe[[]int, int]("sum-of-squares").Each(square).Then(sum).Build()
	if err != nil {
		panic(err)
	}

	// Inspecting the plan does not invoke the handler.
	fmt.Println(flow.Definition().Result)
	// Output: math/sum@v1#1
}
