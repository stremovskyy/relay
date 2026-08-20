package relay_test

import (
	"fmt"

	"github.com/stremovskyy/relay"
)

func ExampleDefine() {
	format := relay.Op[string, string]("greetings", "format", "v1", relay.ReadOnly())
	flow, err := relay.Define("welcome", "v1", func(b *relay.Builder, name relay.Ref[string]) relay.Plan[string] {
		greeting := relay.CallTask(b, format, name)

		return relay.Plan[string]{Result: greeting}
	})
	if err != nil {
		panic(err)
	}

	// Inspecting the plan does not invoke the handler.
	fmt.Println(flow.Definition().Result)
	// Output: greetings/format@v1#1
}
