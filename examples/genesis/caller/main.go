package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/genesis"
	"github.com/stremovskyy/relay/examples/genesis/model"
	"github.com/stremovskyy/relay/examples/infra/worker"
)

func main() {
	if err := serve(); err != nil {
		log.Fatal(err)
	}
}

func serve() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	service := relay.NewService("caller")
	save := relay.NewOperation[[]genesis.Result, int](service, "commit").BindAtomic(commit)
	step := relay.Pipe[genesis.Snapshot, int]("gravity-step").
		Then(genesis.BuildTree).
		Each(genesis.Compute).
		Then(save).
		MustBuild()

	node, db, closeConnections, err := worker.Connect(service, 2, 12*time.Millisecond)
	if err != nil {
		return err
	}

	defer closeConnections()

	flow, err := relay.Register(node, step)
	if err != nil {
		return err
	}

	restore, err := relay.Register(node, relay.Pipe[genesis.Snapshot, []genesis.Block]("restore-tree").
		Then(genesis.BuildTree).MustBuild())
	if err != nil {
		return err
	}

	if err = reset(ctx, db, 1000, 128, true); err != nil {
		return err
	}

	cache := redis.NewClient(&redis.Options{Addr: os.Getenv("REDIS_ADDR")})
	defer cache.Close()

	c := controller{db: db, cache: cache, flow: flow.ForTenant("demo"), restore: restore.ForTenant("demo")}
	server := &http.Server{
		Addr:         ":8080",
		Handler:      c.routes(),
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
	}
	httpDone := make(chan error, 1)
	go func() {
		httpDone <- server.ListenAndServe()
		stop()
	}()

	done := make(chan struct{})
	go func() {
		defer close(done)

		for ctx.Err() == nil {
			err := c.advance(ctx)

			switch {
			case err == nil, errors.Is(err, superseded):
			case errors.Is(err, sql.ErrNoRows):
				time.Sleep(160 * time.Millisecond)

			case ctx.Err() == nil:
				log.Print(err)
				time.Sleep(time.Second)
			}
		}
	}()
	err = node.Serve(ctx)
	stop()
	_ = server.Close()
	<-done

	if httpErr := <-httpDone; !errors.Is(httpErr, http.ErrServerClosed) {
		return httpErr
	}

	return err
}

func (c controller) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/frame", func(w http.ResponseWriter, r *http.Request) {
		state, err := readWorld(c.db.QueryRowContext(r.Context(), selectWorld))
		if err != nil {
			http.Error(w, "checkpoint unavailable", 503)

			return
		}

		points := make([]model.Vec, len(state.Bodies))

		for i, b := range state.Bodies {
			points[i] = b.Position
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"session": state.Session, "step": state.Step, "target": state.Target, "started": state.Started,
			"positions": points, "workers": state.Workers, "caller": state.Caller, "block": state.BlockSize,
			"nodes": state.Nodes, "interactions": state.Interactions, "theta": model.Theta,
			"run": state.Run, "ms": state.Millis, "dt": model.DT,
		})
	})
	mux.HandleFunc("POST /api/{action}", func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		var err error

		switch r.PathValue("action") {
		case "reset":
			var input struct{ Count, Block int }

			if json.NewDecoder(http.MaxBytesReader(w, r.Body, 512)).Decode(&input) != nil ||
				input.Count < 128 || input.Count > 4096 || input.Block < 16 || input.Block > 512 {
				http.Error(w, "invalid star or block count", 400)

				return
			}

			err = reset(ctx, c.db, input.Count, input.Block, false)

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
			http.Error(w, "checkpoint unavailable", 503)

			return
		}

		w.WriteHeader(http.StatusNoContent)
	})

	return http.NewCrossOriginProtection().Handler(mux)
}
