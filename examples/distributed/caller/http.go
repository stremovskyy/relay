package main

import (
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/store"
)

const tenant = "demo"

type response struct {
	ID        string       `json:"id"`
	State     relay.Status `json:"state,omitempty"`
	Completed int          `json:"items_completed,omitempty"`
	Total     int          `json:"items_total,omitempty"`
	Result    *int         `json:"result,omitempty"`
	Code      string       `json:"code,omitempty"`
}

func routes(node *relay.Node, calculator relay.WorkflowClient[[]int, int]) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /runs", func(w http.ResponseWriter, r *http.Request) {
		keys := r.Header.Values("Idempotency-Key")

		if len(keys) != 1 || strings.TrimSpace(keys[0]) == "" || len(keys[0]) > 512 || !utf8.ValidString(keys[0]) {
			http.Error(w, "provide one Idempotency-Key (1 to 512 bytes)", http.StatusBadRequest)

			return
		}

		numbers, ok := readNumbers(http.MaxBytesReader(w, r.Body, 8<<10))

		if !ok {
			http.Error(w, "expected 1 to 256 integers with a valid sum of squares", http.StatusBadRequest)

			return
		}

		run, err := calculator.ForTenant(tenant).WithKey(keys[0]).WithInput(numbers).Submit(r.Context())

		if errors.Is(err, relay.ErrConflict) {
			http.Error(w, "key already used with different numbers", http.StatusConflict)

			return
		}

		if err != nil {
			http.Error(w, "could not submit run", http.StatusInternalServerError)

			return
		}

		w.Header().Set("Location", "/runs/"+run.ID)
		writeJSON(w, http.StatusAccepted, response{ID: run.ID})
	})

	mux.HandleFunc("GET /runs/{id}", func(w http.ResponseWriter, r *http.Request) {
		run := relay.Get[int](node, tenant, r.PathValue("id"))
		status, err := run.Status(r.Context())

		if errors.Is(err, store.ErrNotFound) {
			http.NotFound(w, r)

			return
		}

		if err != nil {
			http.Error(w, "could not read run", http.StatusInternalServerError)

			return
		}

		body := response{
			ID: run.ID, State: status.State, Code: status.Code,
			Completed: status.ItemsCompleted, Total: status.ItemsTotal,
		}

		if status.State == relay.Succeeded {
			result, err := run.Wait(r.Context())
			if err != nil {
				http.Error(w, "could not read result", http.StatusInternalServerError)

				return
			}

			body.Result = &result
		}

		writeJSON(w, http.StatusOK, body)
	})

	return mux
}

func writeJSON(w http.ResponseWriter, status int, body response) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}

// Match Relay's default fanout limit and reject overflow before dispatch.
func readNumbers(body io.Reader) ([]int, bool) {
	data, err := io.ReadAll(body)
	var items []json.RawMessage

	if err != nil || json.Unmarshal(data, &items) != nil || len(items) == 0 || len(items) > 256 {
		return nil, false
	}

	numbers := make([]int, len(items))
	remaining := math.MaxInt

	for i, item := range items {
		n, err := strconv.Atoi(string(item))

		// Divide before multiplying so even the largest int can be checked.
		if err != nil || (n > 0 && n > remaining/n) || (n < 0 && n < remaining/n) {
			return nil, false
		}

		numbers[i] = n
		remaining -= n * n
	}

	return numbers, true
}
