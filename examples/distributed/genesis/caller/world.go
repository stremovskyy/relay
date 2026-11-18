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
	"github.com/stremovskyy/relay/examples/distributed/genesis"
	"github.com/stremovskyy/relay/examples/distributed/genesis/model"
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
	Bodies    []model.Body
	BlockSize int
	Workers   []string
	Run       string
	Caller    string
	Millis    int64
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

func (w world) blocks(digest string) []genesis.Block {
	var jobs []genesis.Block

	for i := 0; i < len(w.Bodies); i += w.BlockSize {
		jobs = append(
			jobs,
			genesis.Block{
				Session: w.Session,
				Step:    w.Step,
				Digest:  digest,
				Start:   i,
				End:     min(i+w.BlockSize, len(w.Bodies)),
			},
		)
	}

	return jobs
}

func (w *world) apply(parts []genesis.Result) error {
	if len(parts) == 0 {
		return relay.Reject("empty_frame")
	}

	jobs := w.blocks(parts[0].Block.Digest)

	if len(jobs) != len(parts) {
		return relay.Reject("incomplete_frame")
	}

	for i, part := range parts {
		job := jobs[i]

		if part.Block != job || len(part.Acceleration) != job.End-job.Start {
			return relay.Reject("unexpected_block")
		}
	}

	w.Workers = make([]string, len(parts))

	for i, part := range parts {
		job := jobs[i]
		model.Advance(w.Bodies[job.Start:job.End], part.Acceleration, w.Step == 0)
		w.Workers[i] = part.Worker
	}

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
	db    *sql.DB
	cache *redis.Client
	flow  relay.WorkflowClient[[]genesis.Block, int]
}

var superseded = errors.New("simulation changed")

func (c controller) advance(ctx context.Context) error {
	w, err := readWorld(c.db.QueryRowContext(ctx, selectWorld+" AND (target>step OR started<>0)"))
	if err != nil {
		return err
	}

	digest, err := genesis.Publish(ctx, c.cache, w.Bodies)
	if err != nil {
		return err
	}

	// All caller replicas derive the same key and immutable arguments.
	key := fmt.Sprintf("%s/%d", w.Session, w.Step)
	run, err := c.flow.WithKey(key).WithInput(w.blocks(digest)).SubmitAtomic(ctx, func(tx relay.Transaction) error {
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

	// Recreate an evicted Redis input from MySQL on a later pass.
	wait, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	_, err = run.Wait(wait)

	return err
}
