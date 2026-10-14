package relay_test

import (
	"fmt"

	"github.com/stremovskyy/relay"
)

func ExampleDefine() {
	square := relay.Op[int, int]("math", "square", "v1", relay.ReadOnly())
	sum := relay.Op[[]int, int]("math", "sum", "v1", relay.ReadOnly())
	flow, err := relay.Define("sum-of-squares", "v1", func(b *relay.Builder, numbers relay.Ref[[]int]) relay.Plan[int] {
		squares := relay.Each(b, square, numbers)
		total := relay.CallTask(b, sum, squares)

		return relay.Plan[int]{Result: total}
	})
	if err != nil {
		panic(err)
	}

	// Inspecting the plan does not invoke the handler.
	fmt.Println(flow.Definition().Result)
	// Output: math/sum@v1#1
}
