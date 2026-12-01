package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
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

// Callers read the small cursor without fetching the entire checkpoint.
type world struct {
	Session                            string
	Step, Target, Completed, BlockSize int
	Started                            int64
	Tree                               genesis.TreeRef
}

const selectWorld = "SELECT session,step,target,started,completed,block_size,tree FROM world WHERE slot=1"

func readWorld(row *sql.Row) (world, error) {
	var w world
	var tree []byte
	err := row.Scan(&w.Session, &w.Step, &w.Target, &w.Started, &w.Completed, &w.BlockSize, &tree)

	if err == nil && len(tree) > 0 {
		err = json.Unmarshal(tree, &w.Tree)
	}

	return w, err
}

func (w world) snapshot(digest string) genesis.Snapshot {
	return genesis.Snapshot{Session: w.Session, Step: w.Step, Digest: digest, BlockSize: w.BlockSize}
}

// Store the exact float64 checkpoint separately from the dashboard sample.
// Index order is deterministic and alternates between the two galaxies.
type preview struct {
	Count        int         `json:"count"`
	Positions    []model.Vec `json:"positions"`
	Workers      []string    `json:"workers"`
	Run          string      `json:"run"`
	Caller       string      `json:"caller"`
	Millis       int64       `json:"ms"`
	Nodes        int         `json:"nodes"`
	Interactions int         `json:"interactions"`
}

func (p preview) encode(bodies []model.Body) ([]byte, error) {
	p.Count = len(bodies)
	p.Positions = make([]model.Vec, min(len(bodies), 16384))

	for i := range p.Positions {
		// Sample whole pairs, including the two cores, across all blocks.
		j := 2*((i/2)*len(bodies)/len(p.Positions)) + i%2
		p.Positions[i] = bodies[j].Position
	}

	return json.Marshal(p)
}

var (
	invalidSize = errors.New("use a positive star count and a block size from 1 to the star count")
	tooLarge    = errors.New("checkpoint exceeds MySQL max_allowed_packet")
)

func reset(ctx context.Context, db *sql.DB, count, block int, initial bool) error {
	if count < 1 || block < 1 || block > count {
		return invalidSize
	}

	var packet int

	if err := db.QueryRowContext(ctx, "SELECT @@max_allowed_packet").Scan(&packet); err != nil {
		return err
	}

	if count > (packet-1)/binary.Size(model.Body{}) {
		return tooLarge
	}

	var nonce [16]byte

	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}

	bodies := model.Galaxies(count)
	raw, err := binary.Append(nil, binary.LittleEndian, bodies)
	if err != nil {
		return err
	}

	view, err := (preview{}).encode(bodies)
	if err != nil {
		return err
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}

	defer tx.Rollback()

	query := "INSERT INTO world(slot,session,step,target,block_size,frame,preview) VALUES(1,?,0,1,?,?,?)"
	if initial {
		query += " ON DUPLICATE KEY UPDATE slot=slot"
	} else {
		query += " AS fresh ON DUPLICATE KEY UPDATE session=fresh.session,step=0,target=1,started=0,completed=0,tree=NULL,block_size=fresh.block_size,frame=fresh.frame,preview=fresh.preview"
	}

	if _, err = tx.ExecContext(ctx, query, hex.EncodeToString(nonce[:]), block, raw, view); err != nil {
		return err
	}

	if !initial {
		if _, err = tx.ExecContext(ctx, "DELETE FROM accelerations"); err != nil {
			return err
		}
	}

	return tx.Commit()
}

// A page is durable until the last page atomically advances the whole world.
type page struct {
	First   int
	Vectors []model.Vec
	Workers []string
	Terms   int
}

func (w world) assemble(parts []genesis.Result) (page, error) {
	if len(parts) == 0 {
		return page{}, relay.Reject("empty_frame")
	}

	tree := parts[0].Block.Tree

	if tree.Stars < 1 || tree.Nodes < 1 || (w.Completed > 0 && w.Tree != tree) {
		return page{}, relay.Reject("unexpected_tree")
	}

	jobs := w.snapshot(tree.Frame).BlocksFrom(tree, w.Completed)

	if len(jobs) != len(parts) {
		return page{}, relay.Reject("incomplete_frame")
	}

	p := page{First: w.Completed, Vectors: make([]model.Vec, jobs[len(jobs)-1].End-w.Completed)}

	for i, job := range jobs {
		part := parts[i]

		if part.Block != job {
			return page{}, relay.Reject("unexpected_block")
		}

		if err := part.Decode(p.Vectors[job.Start-p.First : job.End-p.First]); err != nil {
			return page{}, err
		}

		p.Workers = append(p.Workers, part.Worker)
		p.Terms += part.Interactions
	}

	return p, nil
}

func (p page) stage(ctx context.Context, db *sql.Tx, tree genesis.TreeRef) error {
	vectors, err := binary.Append(nil, binary.LittleEndian, p.Vectors)
	if err != nil {
		return err
	}

	workers, err := json.Marshal(p.Workers)
	if err != nil {
		return err
	}

	ref, err := json.Marshal(tree)
	if err != nil {
		return err
	}

	if _, err = db.ExecContext(ctx, "INSERT INTO accelerations(first_star,workers,terms,vectors) VALUES (?,?,?,?)", p.First, workers, p.Terms, vectors); err != nil {
		return err
	}

	_, err = db.ExecContext(ctx, "UPDATE world SET completed=?, tree=? WHERE slot=1", p.First+len(p.Vectors), ref)

	return err
}

func (p page) complete(ctx context.Context, db *sql.Tx) (page, error) {
	if p.First == 0 {
		return p, nil
	}

	rows, err := db.QueryContext(ctx, "SELECT first_star,workers,terms,vectors FROM accelerations ORDER BY first_star")
	if err != nil {
		return page{}, err
	}

	defer rows.Close()

	all := page{Vectors: make([]model.Vec, p.First, p.First+len(p.Vectors))}
	next := 0

	for rows.Next() {
		var start, terms int
		var owners, data []byte

		if err := rows.Scan(&start, &owners, &terms, &data); err != nil {
			return page{}, err
		}

		var workers []string

		if err := json.Unmarshal(owners, &workers); err != nil {
			return page{}, err
		}

		end := start + len(data)/binary.Size(model.Vec{})

		if start != next || end > p.First || binary.Size(all.Vectors[start:end]) != len(data) {
			return page{}, relay.Reject("invalid_page")
		}

		if _, err = binary.Decode(data, binary.LittleEndian, all.Vectors[start:end]); err != nil {
			return page{}, err
		}

		next = end
		all.Workers = append(all.Workers, workers...)
		all.Terms += terms
	}

	if err = rows.Err(); err != nil {
		return page{}, err
	}

	if next != p.First {
		return page{}, relay.Reject("missing_page")
	}

	all.Vectors = append(all.Vectors, p.Vectors...)
	all.Workers = append(all.Workers, p.Workers...)
	all.Terms += p.Terms
	_, err = db.ExecContext(ctx, "DELETE FROM accelerations")

	return all, err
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

	p, err := w.assemble(parts)
	if err != nil {
		return 0, err
	}

	if p.First+len(p.Vectors) < first.Tree.Stars {
		return w.Step, p.stage(ctx, db, first.Tree)
	}

	p, err = p.complete(ctx, db)
	if err != nil {
		return 0, err
	}

	var raw []byte

	if err = db.QueryRowContext(ctx, "SELECT frame FROM world WHERE slot=1").Scan(&raw); err != nil {
		return 0, err
	}

	if len(raw) != len(p.Vectors)*binary.Size(model.Body{}) {
		return 0, relay.Reject("unexpected_tree")
	}

	bodies := make([]model.Body, len(p.Vectors))

	if _, err = binary.Decode(raw, binary.LittleEndian, bodies); err != nil {
		return 0, err
	}

	model.Advance(bodies, p.Vectors, w.Step == 0)

	if _, err = binary.Encode(raw, binary.LittleEndian, bodies); err != nil {
		return 0, err
	}

	caller, _ := os.Hostname()
	view, err := (preview{
		Workers: p.Workers, Run: tx.Call.RunID(), Caller: caller, Millis: tx.Now().UnixMilli() - w.Started,
		Nodes: first.Tree.Nodes, Interactions: p.Terms,
	}).encode(
		bodies,
	)
	if err != nil {
		return 0, err
	}

	_, err = db.ExecContext(
		ctx,
		"UPDATE world SET target=GREATEST(target,step+1),step=step+1,started=0,completed=0,tree=NULL,frame=?,preview=? WHERE slot=1",
		raw,
		view,
	)

	return w.Step + 1, err
}

type controller struct {
	db      *sql.DB
	cache   *redis.Client
	flow    relay.WorkflowClient[genesis.Snapshot, int]
	more    relay.WorkflowClient[[]genesis.Block, int]
	restore relay.WorkflowClient[genesis.Snapshot, []genesis.Block]
	repair  relay.WorkflowClient[[]genesis.Block, []genesis.Result]
}

var superseded = errors.New("simulation changed")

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
			return superseded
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
