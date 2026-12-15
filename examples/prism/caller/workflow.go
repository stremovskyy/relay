package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/control"
)

type controller struct {
	queues   *control.Queues
	activity *control.Activity
	broker   control.Broker
	db       *sql.DB
	node     *relay.Node
	tiles    relay.WorkflowClient[prism.Patch, int]
	rays     relay.WorkflowClient[prism.Patch, prism.Tile]
}

func (c controller) issue(ctx context.Context, f frame) error {
	defer c.activity.Begin(f.Frame, "", "submit", 1)()

	patch := prism.Patch{Settings: f.Settings, Frame: f.Frame, Until: f.Until, Index: f.Issued}
	key := fmt.Sprintf("frame-%d-tile-%d", f.Frame, f.Issued)
	_, err := c.tiles.WithKey(key).WithInput(patch).SubmitAtomic(ctx, func(tx relay.Transaction) error {
		db, err := tx.SQL()
		if err != nil {
			return err
		}

		return reserveTile(tx.Context(), db, f, tx.Call.RunID())
	})

	return err
}

func commit(tx relay.Transaction, t prism.Tile) (int, error) {
	db, err := tx.SQL()
	if err != nil {
		return 0, err
	}

	ordinal, err := saveTile(tx.Context(), db, t, tx.Call.RunID(), tx.Now())

	if errors.Is(err, errTileMismatch) {
		return 0, relay.Attention("tile_mismatch")
	}

	return ordinal, err
}

func (c controller) probe(ctx context.Context, f frame, x, y int) (receipt, error) {
	// Inspect a single reproducible RGB sample, even on a large CPU render.
	patch := prism.Patch{Settings: f.Settings, Frame: f.Frame, Probe: true, X: x, Y: y}
	patch.Samples, patch.Packet, patch.Level = 1, 1, prism.Scalar
	key := fmt.Sprintf("pixel-%d-%d-%d", f.Frame, x, y)
	defer c.activity.Begin(f.Frame, "", "probe", 1)()

	run, err := c.rays.WithKey(key).WithInput(patch).Submit(ctx)
	if err != nil {
		return receipt{}, err
	}

	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	defer c.activity.Wait(f.Frame, run.ID)()

	tile, err := run.Wait(wait)

	return receipt{Tile: tile, Run: run.ID}, err
}

func (c controller) problem(ctx context.Context, id string) (string, error) {
	status, err := c.node.Status(ctx, "demo", id)
	if err != nil {
		return "", err
	}

	if status.State == relay.RequiresAttention || status.State.Terminal() && status.State != relay.Succeeded {
		return fmt.Sprintf("%s · %s · %.10s", status.State, status.Code, id), nil
	}

	return "", nil
}
