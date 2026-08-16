// Storage and search run in parallel. Activation needs both results.
package main

import (
	"context"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/internal/local"
	"github.com/stremovskyy/relay/examples/workspace/contracts"
	"github.com/stremovskyy/relay/examples/workspace/mysql"
	"github.com/stremovskyy/relay/examples/workspace/services"
)

func main() {
	local.Parse()

	local.RunOnce(
		"workspace", contracts.Creation, create,
		contracts.BindWorkspaces(&services.Workspaces{Store: mysql.Store{}}),
		contracts.BindStorage(&services.Storage{Store: mysql.Namespaces()}),
		contracts.BindSearch(&services.Search{Store: mysql.Indexes()}),
		contracts.BindNotifications(&services.Notifications{Store: mysql.Store{}}),
	)
}

func create(ctx context.Context, node *relay.Node, key relay.Key) error {
	client := contracts.NewCreateClient(node, contracts.Creation)
	run, err := client.Create(ctx, key, contracts.Request{Name: "Engineering", OwnerID: "user-001"})
	if err != nil {
		return err
	}

	active, err := run.Wait(ctx)
	if err != nil {
		return err
	}

	if err := local.Print(ctx, run, "Active workspace "+active.ID); err != nil {
		return err
	}

	if *local.Client {
		return nil
	}

	// The standalone example owns the workers. Keep them alive for AfterSuccess.
	return observeWelcome(ctx, run)
}

func observeWelcome(ctx context.Context, run relay.Run[contracts.Active]) error {
	for {
		snapshot, err := run.Snapshot(ctx)
		if err != nil {
			return err
		}

		for _, step := range snapshot.Steps {
			if step.AfterSuccess {
				switch step.State {
				case "succeeded", "rejected", "attention", "skipped":
					return nil
				}
			}
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}
