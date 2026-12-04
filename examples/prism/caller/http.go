package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/prism"
)

func (c controller) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/frame", func(w http.ResponseWriter, r *http.Request) {
		f, err := c.current(r.Context())
		if err == nil {
			q := r.URL.Query()
			after, _ := strconv.Atoi(q.Get("after"))

			if q.Get("frame") != strconv.FormatInt(f.Frame, 10) || after < 0 || after > f.Finished {
				after = 0
			}

			err = c.page(r.Context(), &f, after)
		}

		respond(w, f, err)
	})
	mux.HandleFunc("POST /api/{action}", func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		body := json.NewDecoder(http.MaxBytesReader(w, r.Body, 512))
		var err error

		switch r.PathValue("action") {
		case "reset":
			var s prism.Settings

			if body.Decode(&s) != nil || !s.Valid() {
				http.Error(w, "invalid settings", 400)

				return
			}

			err = c.reset(ctx, s, false)

		case "pause", "run":
			_, err = c.db.ExecContext(ctx, "UPDATE render SET paused=? WHERE slot=1", r.PathValue("action") == "pause")

		case "probe":
			var q struct {
				Frame int64
				X, Y  int
			}
			f, e := c.current(ctx)
			if e != nil {
				respond(w, nil, e)

				return
			}

			if body.Decode(&q) != nil || f.Frame != q.Frame || q.X < 0 || q.X >= f.Width || q.Y < 0 ||
				q.Y >= f.Height() {
				http.Error(w, "invalid pixel or stale frame", 400)

				return
			}

			patch := prism.Patch{Settings: f.Settings, Frame: f.Frame, Probe: true, X: q.X, Y: q.Y}
			key := fmt.Sprintf("pixel-%d-%d-%d", f.Frame, q.X, q.Y)
			run, e := c.rays.WithKey(key).WithInput(patch).Submit(ctx)
			if e != nil {
				respond(w, nil, e)

				return
			}

			wait, cancel := context.WithTimeout(ctx, 25*time.Second)
			defer cancel()

			tile, e := run.Wait(wait)
			respond(w, receipt{Tile: tile, Run: run.ID}, e)

			return

		default:
			http.NotFound(w, r)

			return
		}

		respond(w, nil, err)
	})

	return http.NewCrossOriginProtection().Handler(mux)
}

func (c controller) page(ctx context.Context, f *frame, after int) error {
	if f.Issued > f.Finished && time.Now().UnixMilli()-max(f.Started, f.Updated) > 4000 {
		var id string

		if err := c.db.QueryRowContext(ctx, "SELECT run_id FROM tiles WHERE frame=? AND ordinal IS NULL LIMIT 1", f.Frame).Scan(&id); err == nil {
			status, err := c.node.Status(ctx, "demo", id)
			if err != nil {
				return err
			}

			if status.State == relay.RequiresAttention || status.State.Terminal() && status.State != relay.Succeeded {
				f.Problem = fmt.Sprintf("%s · %s · %.10s", status.State, status.Code, id)
			}
		}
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

func respond(w http.ResponseWriter, value any, err error) {
	if err != nil {
		log.Print(err)
		http.Error(w, "render unavailable", 503)

		return
	}

	if value == nil {
		w.WriteHeader(http.StatusNoContent)

		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}
