// Start with just the first worker. A later process finishes the same run by ID.
package main

import (
	"context"
	"flag"
	"strings"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/internal/local"
)

var (
	prepare = relay.Op[string, string]("prepare", "prepare", "v1", relay.ReadOnly())
	publish = relay.Op[string, string]("publish", "finish", "v1", relay.ReadOnly())
)

var workflow = relay.MustDefine("restart", "v2", func(b *relay.Builder, in relay.Ref[string]) relay.Plan[string] {
	prepared := relay.CallTask(b, prepare, in)

	return relay.Plan[string]{Result: relay.CallTask(b, publish, prepared)}
})

var id = flag.String("run", "", "resume a previous run")

func main() {
	local.Parse()
	first := relay.Provide(
		"prepare",
		relay.Bind(prepare, func(_ relay.Call, in string) (string, error) { return strings.ToUpper(in), nil }),
	)
	second := relay.Provide(
		"publish",
		relay.Bind(publish, func(_ relay.Call, in string) (string, error) { return in + " / resumed", nil }),
	)

	if *id == "" && *local.Service == "" {
		local.Run("restart", workflow, start, first)

		return
	}

	local.Run("restart", workflow, resume, first, second)
}

func start(ctx context.Context, node *relay.Node, key relay.Key) error {
	run, err := relay.Start(ctx, node, workflow, key, "relay")
	if err != nil {
		return err
	}

	// Exit once MySQL contains the first result, with the publisher offline.
	for {
		page, err := run.InspectPage(ctx, relay.InspectOptions{Limit: 1})
		if err != nil {
			return err
		}

		if len(page.Steps) == 1 && page.Steps[0].State == "succeeded" {
			return local.Print(ctx, run, run.ID)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func resume(ctx context.Context, node *relay.Node, key relay.Key) error {
	run := relay.Get[string](node, key.Tenant, *id)
	result, err := run.Wait(ctx)
	if err != nil {
		return err
	}

	return local.Print(ctx, run, result)
}
