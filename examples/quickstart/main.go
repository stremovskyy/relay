// Greeting passes the greeter's result to the formatter.
package main

import (
	"context"
	"flag"
	"strings"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/internal/local"
	"github.com/stremovskyy/relay/examples/quickstart/contracts"
)

var name = flag.String("name", "World", "greeting recipient")

func main() {
	local.Parse()

	local.RunOnce(
		"quickstart", contracts.Welcome, greet,
		contracts.BindGreeter(greeter{}),
		contracts.BindFormatter(formatter{}),
	)
}

func greet(ctx context.Context, node *relay.Node, key relay.Key) error {
	client := contracts.NewWelcomeClient(node, contracts.Welcome)
	run, err := client.Welcome(ctx, key, contracts.Request{Name: *name})
	if err != nil {
		return err
	}

	greeting, err := run.Wait(ctx)
	if err != nil {
		return err
	}

	return local.Print(ctx, run, greeting.Text)
}

type greeter struct{}

func (greeter) Compose(_ relay.Call, in contracts.Request) (contracts.Draft, error) {
	return contracts.Draft{Text: "Hello, " + strings.TrimSpace(in.Name)}, nil
}

type formatter struct{}

func (formatter) Render(_ relay.Call, in contracts.Draft) (contracts.Greeting, error) {
	return contracts.Greeting{Text: in.Text + "!"}, nil
}
