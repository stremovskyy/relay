package main

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/stremovskyy/relay/examples/genesis/model"
)

func (c controller) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/frame", func(w http.ResponseWriter, r *http.Request) {
		var raw []byte
		var wld world
		err := c.db.QueryRowContext(r.Context(), `SELECT session,step,target,started,completed,block_size,
            IF(CONCAT(session,'/',step)=?, NULL, preview)
            FROM world WHERE slot=1`, r.URL.Query().Get("seen")).
			Scan(&wld.Session, &wld.Step, &wld.Target, &wld.Started, &wld.Completed, &wld.BlockSize, &raw)
		if err != nil {
			http.Error(w, "checkpoint unavailable", http.StatusServiceUnavailable)

			return
		}

		data := make(map[string]json.RawMessage)

		if len(raw) > 0 && json.Unmarshal(raw, &data) != nil {
			http.Error(w, "invalid preview", http.StatusServiceUnavailable)

			return
		}

		for k, v := range map[string]any{
			"session": wld.Session, "step": wld.Step, "target": wld.Target, "started": wld.Started,
			"completed": wld.Completed, "block": wld.BlockSize, "theta": model.Theta, "dt": model.DT,
		} {
			data[k], _ = json.Marshal(v)
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(data)
	})
	mux.HandleFunc("POST /api/{action}", func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		var err error

		switch r.PathValue("action") {
		case "reset":
			var input struct{ Count, Block int }

			if json.NewDecoder(http.MaxBytesReader(w, r.Body, 512)).Decode(&input) != nil {
				http.Error(w, "invalid star or block count", http.StatusBadRequest)

				return
			}

			err = reset(ctx, c.db, input.Count, input.Block, false)

			if errors.Is(err, errInvalidSize) || errors.Is(err, errTooLarge) {
				http.Error(w, err.Error(), http.StatusBadRequest)

				return
			}

		case "run":
			_, err = c.db.ExecContext(ctx, "UPDATE world SET target=step+300 WHERE slot=1")
		case "pause":
			_, err = c.db.ExecContext(ctx, "UPDATE world SET target=step WHERE slot=1")
		case "step":
			_, err = c.db.ExecContext(ctx, "UPDATE world SET target=step+1 WHERE slot=1")

		default:
			http.NotFound(w, r)

			return
		}

		if err != nil {
			http.Error(w, "checkpoint unavailable", http.StatusServiceUnavailable)

			return
		}

		w.WriteHeader(http.StatusNoContent)
	})

	return http.NewCrossOriginProtection().Handler(mux)
}
