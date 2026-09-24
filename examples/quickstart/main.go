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
		relay.Provide("greeter", relay.Bind(contracts.Compose, compose)),
		relay.Provide("formatter", relay.Bind(contracts.Render, render)),
	)
}

func greet(ctx context.Context, node *relay.Node, key relay.Key) error {
	run, err := relay.Start(ctx, node, contracts.Welcome, key, contracts.Request{Name: *name})
	if err != nil {
		return err
	}

	greeting, err := run.Wait(ctx)
	if err != nil {
		return err
	}

	return local.Print(ctx, run, greeting.Text)
}

func compose(_ relay.Call, in contracts.Request) (contracts.Draft, error) {
	return contracts.Draft{Text: "Hello, " + strings.TrimSpace(in.Name)}, nil
}

func render(_ relay.Call, in contracts.Draft) (contracts.Greeting, error) {
	return contracts.Greeting{Text: in.Text + "!"}, nil
}
