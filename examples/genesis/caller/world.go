package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"time"

	"github.com/stremovskyy/relay/examples/genesis"
	"github.com/stremovskyy/relay/examples/genesis/model"
)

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

var (
	errInvalidSize = errors.New("use a positive star count and a block size from 1 to the star count")
	errTooLarge    = errors.New("checkpoint exceeds MySQL max_allowed_packet")
)

func reset(ctx context.Context, db *sql.DB, count, block int, initial bool) error {
	if count < 1 || block < 1 || block > count {
		return errInvalidSize
	}

	var packet int

	if err := db.QueryRowContext(ctx, "SELECT @@max_allowed_packet").Scan(&packet); err != nil {
		return err
	}

	if count > (packet-1)/binary.Size(model.Body{}) {
		return errTooLarge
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
			return page{}, genesis.Invalid("invalid_page")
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
		return page{}, genesis.Invalid("missing_page")
	}

	all.Vectors = append(all.Vectors, p.Vectors...)
	all.Workers = append(all.Workers, p.Workers...)
	all.Terms += p.Terms
	_, err = db.ExecContext(ctx, "DELETE FROM accelerations")

	return all, err
}

func (w world) save(ctx context.Context, db *sql.Tx, parts []genesis.Result, run string, now time.Time) (int, error) {
	first := parts[0].Block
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
		return 0, genesis.Invalid("unexpected_tree")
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
		Workers: p.Workers, Run: run, Caller: caller, Millis: now.UnixMilli() - w.Started,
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

var errSuperseded = errors.New("simulation changed")

func (w world) start(ctx context.Context, db *sql.Tx, now time.Time) error {
	res, err := db.ExecContext(
		ctx,
		"UPDATE world SET started=? WHERE slot=1 AND session=? AND step=? AND target>step",
		now.UnixMilli(),
		w.Session,
		w.Step,
	)
	if err != nil {
		return err
	}

	rows, err := res.RowsAffected()

	if err == nil && rows == 0 {
		return errSuperseded
	}

	return err
}
