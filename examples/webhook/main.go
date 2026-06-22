// A durable signal can arrive before the approvals worker starts waiting.
package main

import (
	"context"
	"flag"
	"log"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/internal/local"
)

var (
	approved = relay.Op[string, string]("approvals", "await", "v1", relay.ReadOnly())
	publish  = relay.Op[string, string]("documents", "publish", "v1", relay.ReadOnly())
)

var workflow = relay.MustDefine("approval", "v2", func(b *relay.Builder, in relay.Ref[string]) relay.Plan[string] {
	decision := relay.CallTask(b, approved, in)

	return relay.Plan[string]{Result: relay.CallTask(b, publish, decision)}
})

var submit = flag.Bool("submit", false, "return after sending the signal")

func main() {
	local.Parse()

	if *submit && (!*local.Client || *local.Key == "") {
		log.Fatal("-submit requires -client and a stable -key")
	}

	local.RunOnce(
		"webhook",
		workflow,
		approve,
		relay.Provide("approvals", relay.Bind(approved, waitForApproval)),
		relay.Provide(
			"documents",
			relay.Bind(publish, func(_ relay.Call, decision string) (string, error) { return decision, nil }),
		),
	)
}

func waitForApproval(call relay.Call, _ string) (string, error) {
	return relay.Await[string](call, "approved", 24*time.Hour)
}

func approve(ctx context.Context, node *relay.Node, key relay.Key) error {
	run, err := relay.Start(ctx, node, workflow, key, "document-001")
	if err != nil {
		return err
	}

	// A real webhook authenticates the sender first. Deliver the same event twice.
	step := workflow.Definition().Nodes[0].ID

	for range 2 {
		if err := node.Signal(ctx, key.Tenant, run.ID, step, "approved", "approval-001", "APPROVED"); err != nil {
			return err
		}
	}

	if *submit {
		return local.Snapshot(ctx, run)
	}

	decision, err := run.Wait(ctx)
	if err != nil {
		return err
	}

	return local.Print(ctx, run, decision)
}
