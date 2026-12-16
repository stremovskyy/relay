package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/genesis"
	"github.com/stremovskyy/relay/examples/genesis/contracts"
	"github.com/stremovskyy/relay/examples/genesis/snapshots"
)

type controller struct {
	db      *sql.DB
	cache   *redis.Client
	flow    relay.WorkflowClient[genesis.Snapshot, int]
	more    relay.WorkflowClient[[]genesis.Block, int]
	restore relay.WorkflowClient[genesis.Snapshot, []genesis.Block]
	repair  relay.WorkflowClient[[]genesis.Block, []genesis.Result]
}

// Avoid refetching the entire binary checkpoint for every page.
func (c controller) publish(ctx context.Context, w world) (string, error) {
	var raw []byte

	if err := c.db.QueryRowContext(ctx, "SELECT frame FROM world WHERE session=? AND step=?", w.Session, w.Step).Scan(&raw); err != nil {
		return "", err
	}

	return snapshots.Publish(ctx, c.cache, raw)
}

func (c controller) advance(ctx context.Context) error {
	w, err := readWorld(c.db.QueryRowContext(ctx, selectWorld+" AND (target>step OR started<>0)"))
	if err != nil {
		return err
	}

	key := fmt.Sprintf("%s/%d/%d", w.Session, w.Step, w.Completed)
	input := w.snapshot(w.Tree.Frame)
	var run relay.Run[int]
	if w.Completed == 0 {
		input.Digest, err = c.publish(ctx, w)
		if err != nil {
			return err
		}

		run, err = c.flow.WithKey(key).WithInput(input).SubmitAtomic(ctx, func(tx relay.Transaction) error {
			db, err := tx.SQL()
			if err != nil {
				return err
			}

			return w.start(tx.Context(), db, tx.Now())
		})
	} else {
		jobs := input.BlocksFrom(w.Tree, w.Completed)
		run, err = c.more.WithKey(key).WithInput(jobs).Submit(ctx)
	}

	if err != nil {
		return err
	}

	// A long calculation does not require another upload. Recheck the
	// cursor on timeout so a reset never waits for an obsolete simulation.
	for {
		if w.Started != 0 {
			if err := c.restoreTree(ctx, run, w, input); err != nil {
				return err
			}
		}

		wait, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err = run.Wait(wait)
		cancel()

		if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			return err
		}

		next, err := readWorld(c.db.QueryRowContext(ctx, selectWorld))
		if err != nil {
			return err
		}

		if next.Session != w.Session || next.Step != w.Step || next.Completed != w.Completed {
			return errSuperseded
		}

		w = next
	}
}

// If Redis lost the tree after BuildTree committed, rebuild only that cache entry.
func (c controller) restoreTree(ctx context.Context, run relay.Run[int], w world, input genesis.Snapshot) error {
	status, err := run.Status(ctx)

	if err != nil || status.State.Terminal() {
		return err
	}

	present, err := snapshots.KeepTree(ctx, c.cache, input.Digest)

	if err != nil || present {
		return err
	}

	if _, err = c.publish(ctx, w); err != nil || status.ItemsTotal == 0 {
		return err
	}

	key := fmt.Sprintf("%s/%d", run.ID, time.Now().Unix()/4)
	_, err = c.restore.WithKey(key).WithInput(input).Submit(ctx)

	return err
}

// The final page and the new checkpoint commit in the same transaction.
// A late page from a previous session cannot change the new world.
func (c *controller) commit(tx relay.Transaction, parts []genesis.Result) (int, error) {
	if len(parts) == 0 {
		return 0, relay.Reject("empty_frame")
	}

	db, err := tx.SQL()
	if err != nil {
		return 0, err
	}

	ctx := tx.Context()
	w, err := readWorld(db.QueryRowContext(ctx, selectWorld+" FOR UPDATE"))
	if err != nil {
		return 0, err
	}

	first := parts[0].Block

	if w.Session != first.Session || w.Step != first.Step || w.Completed != first.Start {
		return w.Step, nil
	}

	if err = c.resolve(ctx, tx.Call.RunID(), parts); err != nil {
		return 0, err
	}

	step, err := w.save(ctx, db, parts, tx.Call.RunID(), tx.Now())

	return step, contracts.Failure(err)
}

// Resolve an evicted acceleration by scheduling only the missing work.
// The repair uses the same immutable tree and never changes the world.
func (c *controller) resolve(ctx context.Context, run string, parts []genesis.Result) error {
	missing, err := snapshots.Resolve(ctx, c.cache, parts)
	if err != nil {
		return relay.Retry("cache_unavailable", time.Second)
	}

	if len(missing) == 0 {
		return nil
	}

	key := fmt.Sprintf("%s/%d", run, time.Now().Unix()/4)

	if _, err = c.repair.WithKey(key).WithInput(missing).Submit(ctx); err != nil && !errors.Is(err, relay.ErrConflict) {
		return relay.Retry("repair_unavailable", time.Second)
	}

	return relay.Retry("acceleration_unavailable", time.Second)
}
