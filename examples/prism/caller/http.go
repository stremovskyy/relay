package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"

	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/control"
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

		var live map[string]json.RawMessage
		var queues map[string]control.Queue

		if err == nil && r.URL.Query().Get("live") == "1" {
			live = c.broker.Activity(r.Context(), f.Frame)
			queues = c.queues.Read(c.broker)
		}

		respond(w, struct {
			frame
			Slots  map[string]int
			Live   map[string]json.RawMessage
			Queues map[string]control.Queue
		}{f, control.Slots, live, queues}, err)
	})
	mux.HandleFunc("POST /api/{action}", func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		body := json.NewDecoder(http.MaxBytesReader(w, r.Body, 512))
		var err error

		switch r.PathValue("action") {
		case "reset":
			var s prism.Settings

			if body.Decode(&s) != nil || !s.Valid() {
				http.Error(w, "invalid settings", http.StatusBadRequest)

				return
			}

			err = c.reset(ctx, s, false)

		case "stop":
			var q struct{ Frame int64 }

			if body.Decode(&q) != nil || q.Frame < 1 {
				http.Error(w, "frame required", http.StatusBadRequest)

				return
			}

			f, e := c.current(ctx)
			err = e

			if err == nil && f.Frame == q.Frame {
				err = c.stop(ctx, f)
			}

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

			if body.Decode(&q) != nil || f.Stopped || f.Frame != q.Frame || q.X < 0 || q.X >= f.Width || q.Y < 0 ||
				q.Y >= f.Height() {
				http.Error(w, "invalid pixel or stale frame", http.StatusBadRequest)

				return
			}

			result, e := c.probe(ctx, f, q.X, q.Y)

			if errors.Is(e, context.DeadlineExceeded) {
				w.WriteHeader(http.StatusAccepted)

				return
			}

			respond(w, result, e)

			return

		default:
			http.NotFound(w, r)

			return
		}

		respond(w, nil, err)
	})

	return http.NewCrossOriginProtection().Handler(mux)
}

func respond(w http.ResponseWriter, value any, err error) {
	if err != nil {
		log.Print(err)
		http.Error(w, "render unavailable", http.StatusServiceUnavailable)

		return
	}

	if value == nil {
		w.WriteHeader(http.StatusNoContent)

		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}
