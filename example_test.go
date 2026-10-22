package relay_test

import (
	"fmt"

	"github.com/stremovskyy/relay"
)

func ExamplePipe() {
	square := relay.Op[int, int]("math", "square", "v1", relay.ReadOnly())
	sum := relay.Op[[]int, int]("math", "sum", "v1", relay.ReadOnly())
	flow, err := relay.Pipe[[]int, int]("sum-of-squares", "v1").Each(square).Then(sum).Build()
	if err != nil {
		panic(err)
	}

	// Inspecting the plan does not invoke the handler.
	fmt.Println(flow.Definition().Result)
	// Output: math/sum@v1#1
}
