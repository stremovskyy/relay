package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/virtualcpu/machine"
)

//go:embed web
var assets embed.FS

func routes(node *relay.Node, send machine.Dispatch, broker *redis.Client) http.Handler {
	mux := http.NewServeMux()
	var running sync.RWMutex
	mux.HandleFunc("POST /api/scale", scaler(broker, &running))
	web, _ := fs.Sub(assets, "web")
	mux.Handle("GET /", http.FileServerFS(web))
	mux.HandleFunc("GET /api/cluster", cluster(broker))
	mux.HandleFunc("GET /api/levels", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(machine.Levels)
	})
	mux.HandleFunc("GET /api/runs/{id}", func(w http.ResponseWriter, r *http.Request) {
		status, err := node.Status(r.Context(), "demo", r.PathValue("id"))
		if err != nil {
			http.NotFound(w, r)

			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(status)
	})
	mux.HandleFunc("POST /api/run", func(w http.ResponseWriter, r *http.Request) {
		if !running.TryRLock() {
			http.Error(w, "Wait for scaling to finish", http.StatusConflict)

			return
		}

		defer running.RUnlock()

		var req struct {
			Level   int
			Program string
			ID      string
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16384))
		decoder.DisallowUnknownFields()

		if decoder.Decode(&req) != nil || decoder.Decode(&struct{}{}) != io.EOF {
			http.Error(w, "expected JSON with Level and Program (max 16 KiB)", http.StatusBadRequest)

			return
		}

		if req.ID == "" {
			req.ID = rand.Text()
		}

		key := fmt.Sprintf("%x", sha256.Sum256(fmt.Appendf(nil, "%d/%q/%q", req.Level, req.ID, req.Program)))
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Minute)
		defer cancel()

		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Cache-Control", "no-store")
		enc := json.NewEncoder(w)
		start := time.Now()
		emit := func(e machine.Event) error {
			if e.Type == "done" {
				e.ElapsedMicros = time.Since(start).Microseconds()
			}

			if err := enc.Encode(e); err != nil {
				return err
			}

			return http.NewResponseController(w).Flush()
		}

		count, err := machine.Run(ctx, key, req.Level, req.Program, send, emit)
		if err != nil {
			enc.Encode(machine.Event{Type: "error", Result: err.Error(), Count: count})
		}
	})

	return http.NewCrossOriginProtection().Handler(mux)
}

func dashboard(ctx context.Context, node *relay.Node, send machine.Dispatch, broker *redis.Client) error {
	s := http.Server{
		Addr:         ":8080",
		Handler:      routes(node, send, broker),
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 6 * time.Minute,
	}
	stop := context.AfterFunc(ctx, func() { s.Close() })
	defer stop()

	if err := s.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	return nil
}
