package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stremovskyy/relay/examples/virtualcpu/machine"
)

// Only run.sh controls Compose. Serialize changes and keep the configuration
// fixed while a program runs, including requests from other browser tabs.
func scaler(broker *redis.Client, running *sync.RWMutex) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Gate     string
			Replicas int
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256))
		decoder.DisallowUnknownFields()

		if decoder.Decode(&req) != nil || decoder.Decode(&struct{}{}) != io.EOF ||
			machine.Gate(req.Gate) == nil || req.Replicas < 1 || req.Replicas > 4 {
			http.Error(w, "Choose a gate and 1–4 replicas", http.StatusBadRequest)

			return
		}

		if !running.TryLock() {
			http.Error(w, "Wait for the running program or scale request to finish", http.StatusConflict)

			return
		}

		defer running.Unlock()

		// A browser disconnect must not release the lock mid-resize.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 45*time.Second)
		defer cancel()

		role := strings.ToLower(req.Gate)
		ticket := rand.Text()
		request := fmt.Sprintf("%s %d %s", role, req.Replicas, ticket)

		if err := broker.RPush(ctx, "virtualcpu:scale", request).Err(); err != nil {
			http.Error(w, "Redis could not queue the scale request", http.StatusServiceUnavailable)

			return
		}

		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()

		ready := false

		for {
			select {
			case <-ctx.Done():
				http.Error(
					w,
					"Workers did not report the requested size. Check run.sh and the instance table.",
					http.StatusGatewayTimeout,
				)

				return
			case <-tick.C:
			}

			if !ready {
				status, err := broker.Get(ctx, "virtualcpu:scaled:"+ticket).Result()

				if err == redis.Nil {
					continue
				}

				if err != nil || status != "ok" {
					http.Error(w, "Compose failed to scale the gate. Check run.sh.", http.StatusServiceUnavailable)

					return
				}

				ready = true
			}

			nodes, err := instances(ctx, broker)
			if err != nil {
				continue
			}

			count := 0

			for _, n := range nodes {
				if n.Service == role && n.Recent {
					count++
				}
			}

			if count == req.Replicas {
				w.WriteHeader(http.StatusNoContent)

				return
			}
		}
	}
}
