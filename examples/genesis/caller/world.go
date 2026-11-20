package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/genesis"
	"github.com/stremovskyy/relay/examples/genesis/model"
	"github.com/stremovskyy/relay/examples/genesis/snapshots"
)

// The caller replicas share one active world. Each step is a separate
// idempotent workflow, so the plan and its journal stay bounded per run.
type world struct {
	Session      string
	Step, Target int
	Started      int64

	frame
}

type frame struct {
	Bodies              []model.Body
	BlockSize           int
	Workers             []string
	Run                 string
	Caller              string
	Millis              int64
	Nodes, Interactions int
}

func reset(ctx context.Context, db *sql.DB, count, block int, initial bool) error {
	var nonce [16]byte

	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}

	data, err := json.Marshal(frame{Bodies: model.Galaxies(count), BlockSize: block})
	if err != nil {
		return err
	}

	query := "INSERT INTO world(slot,session,step,target,frame) VALUES(1,?,0,1,?)"
	if initial {
		query += " ON DUPLICATE KEY UPDATE slot=slot"
	} else {
		query += " AS fresh ON DUPLICATE KEY UPDATE session=fresh.session,step=0,target=1,started=0,frame=fresh.frame"
	}
	_, err = db.ExecContext(ctx, query, hex.EncodeToString(nonce[:]), data)

	return err
}

func readWorld(row *sql.Row) (world, error) {
	var w world
	var data []byte

	if err := row.Scan(&w.Session, &w.Step, &w.Target, &w.Started, &data); err != nil {
		return w, err
	}

	err := json.Unmarshal(data, &w.frame)

	return w, err
}

const selectWorld = "SELECT session,step,target,started,frame FROM world WHERE slot=1"

func (w world) snapshot(digest string) genesis.Snapshot {
	return genesis.Snapshot{Session: w.Session, Step: w.Step, Digest: digest, BlockSize: w.BlockSize}
}

func (w *world) apply(parts []genesis.Result) error {
	if len(parts) == 0 {
		return relay.Reject("empty_frame")
	}

	tree := parts[0].Block.Tree

	if tree.Stars != len(w.Bodies) || tree.Nodes < 1 {
		return relay.Reject("unexpected_tree")
	}

	jobs := w.snapshot(tree.Frame).Blocks(tree)

	if len(jobs) != len(parts) {
		return relay.Reject("incomplete_frame")
	}

	acceleration := make([]model.Vec, len(w.Bodies))
	workers := make([]string, len(parts))
	terms := 0

	for i, part := range parts {
		job := jobs[i]

		if part.Block != job {
			return relay.Reject("unexpected_block")
		}

		if err := part.Decode(acceleration[job.Start:job.End]); err != nil {
			return err
		}

		workers[i] = part.Worker
		terms += part.Interactions
	}

	model.Advance(w.Bodies, acceleration, w.Step == 0)
	w.Workers, w.Nodes, w.Interactions = workers, tree.Nodes, terms

	return nil
}

// Commit the next frame and the workflow result in one MySQL transaction.
// An old run can still settle after a reset, but cannot change the new world.
func commit(tx relay.Transaction, parts []genesis.Result) (int, error) {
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

	if w.Session != parts[0].Block.Session || w.Step != parts[0].Block.Step {
		return w.Step, nil
	}

	if err = w.apply(parts); err != nil {
		return 0, err
	}

	w.Millis = tx.Now().UnixMilli() - w.Started
	w.Run = tx.Call.RunID()
	w.Caller, _ = os.Hostname()
	data, err := json.Marshal(w.frame)
	if err != nil {
		return 0, err
	}

	_, err = db.ExecContext(
		ctx,
		"UPDATE world SET target=GREATEST(target,step+1), step=step+1, started=0, frame=? WHERE slot=1",
		data,
	)

	return w.Step + 1, err
}

type controller struct {
	db      *sql.DB
	cache   *redis.Client
	flow    relay.WorkflowClient[genesis.Snapshot, int]
	restore relay.WorkflowClient[genesis.Snapshot, []genesis.Block]
}

var superseded = errors.New("simulation changed")

func (c controller) advance(ctx context.Context) error {
	w, err := readWorld(c.db.QueryRowContext(ctx, selectWorld+" AND (target>step OR started<>0)"))
	if err != nil {
		return err
	}

	digest, err := snapshots.Publish(ctx, c.cache, w.Bodies)
	if err != nil {
		return err
	}

	// All caller replicas derive the same key and immutable arguments.
	key := fmt.Sprintf("%s/%d", w.Session, w.Step)
	input := w.snapshot(digest)
	run, err := c.flow.WithKey(key).WithInput(input).SubmitAtomic(ctx, func(tx relay.Transaction) error {
		db, err := tx.SQL()
		if err != nil {
			return err
		}

		res, err := db.ExecContext(
			tx.Context(),
			"UPDATE world SET started=? WHERE slot=1 AND session=? AND step=? AND target>step",
			tx.Now().UnixMilli(),
			w.Session,
			w.Step,
		)
		if err != nil {
			return err
		}

		rows, err := res.RowsAffected()

		if err == nil && rows == 0 {
			return superseded
		}

		return err
	})
	if err != nil {
		return err
	}

	if w.Started != 0 {
		if err := c.restoreTree(ctx, run, input); err != nil {
			return err
		}
	}

	// Reload the checkpoint on timeout so evicted inputs can be republished.
	wait, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	_, err = run.Wait(wait)

	return err
}

// A committed BuildTree will not be replayed by Relay. If Redis lost the
// tree while blocks are outstanding, repopulate just that cache entry.
func (c controller) restoreTree(ctx context.Context, run relay.Run[int], input genesis.Snapshot) error {
	status, err := run.Status(ctx)

	if err != nil || status.ItemsCompleted == status.ItemsTotal {
		return err
	}

	present, err := snapshots.HasTree(ctx, c.cache, input.Digest)

	if err != nil || present {
		return err
	}

	// Coalesce concurrent callers but allow a later eviction of the same tree.
	key := fmt.Sprintf("%s/%d", run.ID, time.Now().Unix()/4)
	_, err = c.restore.WithKey(key).WithInput(input).Submit(ctx)

	return err
}
