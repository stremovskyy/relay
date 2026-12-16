package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/stremovskyy/relay/examples/prism"
)

type frame struct {
	PendingPackets int

	prism.Settings

	Frame, Started, Updated, Until int64
	Issued, Finished, Total        int
	Paused, Stopped                bool
	Problem                        string
	Tiles                          []json.RawMessage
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

	var previous int64

	if err = tx.QueryRowContext(ctx, "SELECT frame FROM render WHERE slot=1 FOR UPDATE").Scan(&previous); err != nil {
		return err
	}

	_, err = tx.ExecContext(ctx, `UPDATE render SET stopped=false,frame=frame+1,settings=?,issued=0,finished=0,
            paused=false,started=?,updated=0 WHERE slot=1`, string(raw), time.Now().UnixMilli())
	if err != nil {
		return err
	}

	if _, err = tx.ExecContext(ctx, "DELETE FROM tiles"); err != nil {
		return err
	}

	if err = tx.Commit(); err != nil {
		return err
	}

	if err = c.broker.Stop(ctx, previous); err != nil {
		log.Print(err)
	}

	return nil
}

func (c controller) current(ctx context.Context) (frame, error) {
	var f frame
	var raw []byte
	err := c.db.QueryRowContext(ctx, `SELECT frame,settings,issued,finished,paused,stopped,started,updated FROM render WHERE slot=1`).
		Scan(&f.Frame, &raw, &f.Issued, &f.Finished, &f.Paused, &f.Stopped, &f.Started, &f.Updated)
	if err != nil {
		return f, err
	}

	if err = json.Unmarshal(raw, &f.Settings); err != nil {
		return f, err
	}

	f.Total = f.Count()
	f.Until = f.Started + int64(f.Seconds)*1000

	return f, nil
}

func (c controller) stop(ctx context.Context, f frame) error {
	result, err := c.db.ExecContext(
		ctx,
		"UPDATE render SET stopped=true,updated=? WHERE slot=1 AND frame=? AND NOT stopped AND finished<?",
		time.Now().UnixMilli(),
		f.Frame, f.Total,
	)
	if err != nil {
		return err
	}

	if n, err := result.RowsAffected(); err != nil || n == 0 && !f.Stopped {
		return err
	}

	return c.broker.Stop(ctx, f.Frame)
}

var errMoved = errors.New("render cursor moved")

// The window applies to the whole cluster. Replicas racing for a tile
// submit the same key and advance the cursor in the submission transaction.
func (c controller) schedule(ctx context.Context) {
	for ctx.Err() == nil {
		f, err := c.current(ctx)

		if err == nil && !f.Stopped && f.Finished < f.Total && time.Now().UnixMilli() >= f.Until {
			err = c.stop(ctx, f)
			if err == nil {
				continue
			}
		}

		if err == nil {
			if f.Stopped || f.Paused || f.Issued == f.Total {
				time.Sleep(150 * time.Millisecond)
				continue
			}

			if f.Issued-f.Finished >= f.Window {
				time.Sleep(20 * time.Millisecond)
				continue
			}

			err = c.issue(ctx, f)
		}

		if err != nil && !errors.Is(err, errMoved) && ctx.Err() == nil {
			log.Print(err)
			time.Sleep(time.Second)
		}
	}
}

func reserveTile(ctx context.Context, db *sql.Tx, f frame, runID string) error {
	res, err := db.ExecContext(
		ctx,
		"UPDATE render SET issued=issued+1 WHERE slot=1 AND frame=? AND issued=? AND NOT paused AND NOT stopped",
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
		return errMoved
	}

	_, err = db.ExecContext(
		ctx,
		"INSERT INTO tiles(frame,tile,run_id) VALUES(?,?,?)",
		f.Frame,
		f.Issued,
		runID,
	)

	return err
}

var errTileMismatch = errors.New("tile mismatch")

// The sequence number is assigned under the frame lock. A slow tile
// cannot slip behind a browser's cursor, even with several callers.
func saveTile(ctx context.Context, db *sql.Tx, t prism.Tile, runID string, now time.Time) (int, error) {
	var ordinal int
	err := db.QueryRowContext(ctx, "SELECT finished+1 FROM render WHERE slot=1 AND frame=? AND NOT stopped FOR UPDATE", t.Frame).
		Scan(&ordinal)

	// A previous frame may still have tiles in flight after reset.
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}

	if err != nil {
		return 0, err
	}

	data, err := json.Marshal(receipt{Tile: t, Run: runID, Ordinal: ordinal})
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
		runID,
	)
	if err != nil {
		return 0, err
	}

	n, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}

	if n != 1 {
		return 0, errTileMismatch
	}

	_, err = db.ExecContext(ctx, "UPDATE render SET finished=?,updated=? WHERE slot=1", ordinal, now.UnixMilli())

	return ordinal, err
}

func (c controller) page(ctx context.Context, f *frame, after int) error {
	now := time.Now().UnixMilli()

	if !f.Stopped && now < f.Until && f.Issued > f.Finished && now-max(f.Started, f.Updated) > 4000 {
		var id string

		if err := c.db.QueryRowContext(ctx, "SELECT run_id FROM tiles WHERE frame=? AND ordinal IS NULL LIMIT 1", f.Frame).Scan(&id); err == nil {
			problem, err := c.problem(ctx, id)
			if err != nil {
				return err
			}

			f.Problem = problem
		}
	}

	if !f.Stopped && f.Level != prism.Bands && f.Finished < f.Issued {
		pending, err := c.db.QueryContext(ctx, "SELECT tile FROM tiles WHERE frame=? AND ordinal IS NULL", f.Frame)
		if err != nil {
			return err
		}

		defer pending.Close()

		var indexes []int

		for pending.Next() {
			var index int

			if err := pending.Scan(&index); err != nil {
				return err
			}

			indexes = append(indexes, index)
		}

		if err := pending.Err(); err != nil {
			return err
		}

		f.PendingPackets = c.broker.Pending(ctx, f.Frame, indexes)
	}

	if after == f.Finished {
		return nil
	}

	rows, err := c.db.QueryContext(
		ctx,
		`SELECT data FROM tiles WHERE frame=? AND ordinal>? AND ordinal<=? ORDER BY ordinal LIMIT 16`,
		f.Frame,
		after,
		f.Finished,
	)
	if err != nil {
		return err
	}

	defer rows.Close()

	for rows.Next() {
		var data []byte

		if err := rows.Scan(&data); err != nil {
			return err
		}

		f.Tiles = append(f.Tiles, data)
	}

	return rows.Err()
}
