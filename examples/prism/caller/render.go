package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/prism"
)

type controller struct {
	db    *sql.DB
	node  *relay.Node
	tiles relay.WorkflowClient[prism.Patch, int]
	rays  relay.WorkflowClient[prism.Patch, prism.Tile]
}

type frame struct {
	prism.Settings

	Frame, Started, Updated int64
	Issued, Finished, Total int
	Paused                  bool
	Problem                 string
	Tiles                   []json.RawMessage
}

type receipt struct {
	prism.Tile

	Run     string
	Ordinal int
}

func (c controller) reset(ctx context.Context, s prism.Settings, initial bool) error {
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}

	if initial {
		_, err = c.db.ExecContext(
			ctx,
			"INSERT IGNORE INTO render(slot,frame,settings,started) VALUES(1,1,?,?)",
			string(raw),
			time.Now().UnixMilli(),
		)

		return err
	}

	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}

	defer tx.Rollback()

	_, err = tx.ExecContext(ctx, `UPDATE render SET frame=frame+1,settings=?,issued=0,finished=0,
            paused=false,started=?,updated=0 WHERE slot=1`, string(raw), time.Now().UnixMilli())
	if err != nil {
		return err
	}

	if _, err = tx.ExecContext(ctx, "DELETE FROM tiles"); err != nil {
		return err
	}

	return tx.Commit()
}

func (c controller) current(ctx context.Context) (frame, error) {
	var f frame
	var raw []byte
	err := c.db.QueryRowContext(ctx, `SELECT frame,settings,issued,finished,paused,started,updated FROM render WHERE slot=1`).
		Scan(&f.Frame, &raw, &f.Issued, &f.Finished, &f.Paused, &f.Started, &f.Updated)
	if err != nil {
		return f, err
	}

	if err = json.Unmarshal(raw, &f.Settings); err != nil {
		return f, err
	}

	f.Total = f.Count()

	return f, nil
}

var moved = errors.New("render cursor moved")

// The window applies to the whole cluster. Replicas racing for a tile
// submit the same key and advance the cursor in the submission transaction.
func (c controller) schedule(ctx context.Context) {
	for ctx.Err() == nil {
		f, err := c.current(ctx)
		if err == nil {
			if f.Paused || f.Issued == f.Total {
				time.Sleep(150 * time.Millisecond)
				continue
			}

			if f.Issued-f.Finished >= 10 {
				time.Sleep(20 * time.Millisecond)
				continue
			}

			err = c.issue(ctx, f)
		}

		if err != nil && !errors.Is(err, moved) && ctx.Err() == nil {
			log.Print(err)
			time.Sleep(time.Second)
		}
	}
}

func (c controller) issue(ctx context.Context, f frame) error {
	patch := prism.Patch{Settings: f.Settings, Frame: f.Frame, Index: f.Issued}
	key := fmt.Sprintf("frame-%d-tile-%d", f.Frame, f.Issued)
	_, err := c.tiles.WithKey(key).WithInput(patch).SubmitAtomic(ctx, func(tx relay.Transaction) error {
		db, err := tx.SQL()
		if err != nil {
			return err
		}

		res, err := db.ExecContext(
			tx.Context(),
			"UPDATE render SET issued=issued+1 WHERE slot=1 AND frame=? AND issued=? AND NOT paused",
			f.Frame,
			f.Issued,
		)
		if err != nil {
			return err
		}

		n, err := res.RowsAffected()
		if err != nil {
			return err
		}

		if n == 0 {
			return moved
		}

		_, err = db.ExecContext(
			tx.Context(),
			"INSERT INTO tiles(frame,tile,run_id) VALUES(?,?,?)",
			f.Frame,
			f.Issued,
			tx.Call.RunID(),
		)

		return err
	})

	return err
}

// The sequence number is assigned under the frame lock. A slow tile
// cannot slip behind a browser's cursor, even with several callers.
func commit(tx relay.Transaction, t prism.Tile) (int, error) {
	db, err := tx.SQL()
	if err != nil {
		return 0, err
	}

	ctx := tx.Context()
	var ordinal int
	err = db.QueryRowContext(ctx, "SELECT finished+1 FROM render WHERE slot=1 AND frame=? FOR UPDATE", t.Frame).
		Scan(&ordinal)

	// A previous frame may still have tiles in flight after reset.
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}

	if err != nil {
		return 0, err
	}

	data, err := json.Marshal(receipt{Tile: t, Run: tx.Call.RunID(), Ordinal: ordinal})
	if err != nil {
		return 0, err
	}

	result, err := db.ExecContext(
		ctx,
		"UPDATE tiles SET ordinal=?,data=? WHERE frame=? AND tile=? AND run_id=? AND ordinal IS NULL",
		ordinal,
		data,
		t.Frame,
		t.Index,
		tx.Call.RunID(),
	)
	if err != nil {
		return 0, err
	}

	n, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}

	if n != 1 {
		return 0, relay.Attention("tile_mismatch")
	}

	_, err = db.ExecContext(ctx, "UPDATE render SET finished=?,updated=? WHERE slot=1", ordinal, tx.Now().UnixMilli())

	return ordinal, err
}
