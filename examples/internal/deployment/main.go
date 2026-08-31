// Command deployment runs one payment service with MySQL, Redis/Asynq and configured HTTP gateways.
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	_ "github.com/go-sql-driver/mysql"
	"github.com/hibiken/asynq"
	"github.com/stremovskyy/relay"
	relayasynq "github.com/stremovskyy/relay/adapters/asynq"
	"github.com/stremovskyy/relay/examples/payment/contracts"
	paymentworker "github.com/stremovskyy/relay/examples/payment/worker"
	"github.com/stremovskyy/relay/security"
	"github.com/stremovskyy/relay/store"
	"github.com/stremovskyy/relay/store/sqlstore"
)

func main() {
	if err := run(); err != nil {
		slog.Error("relay service stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	service := os.Getenv("SERVICE")
	dsn := os.Getenv("DATABASE_DSN")
	token := os.Getenv("API_TOKEN")
	tenant := os.Getenv("RELAY_TENANT")

	if dsn == "" || len(token) < 24 || strings.ContainsAny(token, " \t\r\n") || strings.TrimSpace(tenant) == "" ||
		len(tenant) > 128 || !utf8.ValidString(tenant) {
		return errors.New("valid DATABASE_DSN, RELAY_TENANT and API_TOKEN (24+ bytes without whitespace) required")
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return err
	}

	defer db.Close()

	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(3 * time.Minute)
	boot, bootCancel := context.WithTimeout(ctx, 30*time.Second)
	defer bootCancel()

	if err = db.PingContext(boot); err != nil {
		return err
	}

	journal, err := sqlstore.New(db, sqlstore.MySQL)
	if err != nil {
		return err
	}

	if err = journal.Check(boot); err != nil {
		return fmt.Errorf(
			"journal schema unavailable, initialize the database with store/sqlstore/schema/mysql.sql: %w",
			err,
		)
	}

	auth, err := loadAuth(service)
	if err != nil {
		return err
	}

	redisURL := os.Getenv("REDIS_URL")

	if redisURL == "" {
		return errors.New("REDIS_URL is required")
	}

	redisOpt, err := asynq.ParseRedisURI(redisURL)
	if err != nil {
		return errors.New("invalid REDIS_URL")
	}

	namespace := os.Getenv("RELAY_NAMESPACE")

	if namespace == "" {
		namespace = "payments-native-v2"
	}

	queue, err := relayasynq.Queue(namespace, service)
	if err != nil {
		return err
	}

	client := asynq.NewClient(redisOpt)
	defer client.Close()

	if err = client.Ping(); err != nil {
		return err
	}

	worker := asynq.NewServer(redisOpt, asynq.Config{
		Concurrency: 8, Queues: map[string]int{queue: 1}, ShutdownTimeout: 10 * time.Second,
		BaseContext: func() context.Context { return ctx },
	})
	transport, err := relayasynq.NewWithServer(
		client,
		worker,
		relayasynq.Config{Namespace: namespace, Service: service},
	)
	if err != nil {
		return err
	}

	svc, err := paymentworker.Bind(service)
	if err != nil {
		return err
	}

	node, err := relay.New(
		relay.Config{
			Namespace:   namespace,
			Service:     service,
			Store:       journal,
			Transport:   transport,
			Auth:        auth,
			Definitions: []relay.Definition{contracts.Payment},
		},
		svc,
	)
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	payments := contracts.NewPayClient(node, contracts.Payment)

	if service == "banker" {
		mux.HandleFunc("POST /payments", func(w http.ResponseWriter, r *http.Request) {
			key := r.Header.Get("Idempotency-Key")

			if len(r.Header.Values("Idempotency-Key")) != 1 || strings.TrimSpace(key) == "" || len(key) > 512 ||
				!utf8.ValidString(key) {
				http.Error(w, "one valid Idempotency-Key required", http.StatusBadRequest)

				return
			}

			r.Body = http.MaxBytesReader(w, r.Body, 32<<10)
			decoder := json.NewDecoder(r.Body)
			decoder.DisallowUnknownFields()
			var request contracts.Request

			if err := decoder.Decode(&request); err != nil {
				http.Error(w, "invalid JSON", http.StatusBadRequest)

				return
			}

			var extra any

			if err := decoder.Decode(&extra); err != io.EOF {
				http.Error(w, "one JSON document required", http.StatusBadRequest)

				return
			}

			if err := request.Validate(); err != nil {
				http.Error(w, "invalid payment", http.StatusBadRequest)

				return
			}

			operation, err := payments.Pay(r.Context(), relay.Key{Tenant: tenant, Value: key}, request)

			if errors.Is(err, relay.ErrConflict) {
				http.Error(w, "idempotency conflict", http.StatusConflict)

				return
			}

			if err != nil {
				http.Error(w, "acceptance unavailable", http.StatusServiceUnavailable)

				return
			}

			writeJSON(w, http.StatusAccepted, map[string]string{"operation_id": operation.ID})
		})
	}

	mux.HandleFunc("GET /operations/{id}", func(w http.ResponseWriter, r *http.Request) {
		snap, err := node.Snapshot(r.Context(), tenant, r.PathValue("id"))

		if errors.Is(err, store.ErrNotFound) {
			http.NotFound(w, r)

			return
		}

		if err != nil {
			http.Error(w, "state unavailable", http.StatusServiceUnavailable)

			return
		}

		writeJSON(w, http.StatusOK, snap)
	})
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		if err := db.PingContext(r.Context()); err != nil {
			http.Error(w, "DB unavailable", http.StatusServiceUnavailable)

			return
		}

		if err := client.Ping(); err != nil {
			http.Error(w, "Redis unavailable", http.StatusServiceUnavailable)

			return
		}

		w.WriteHeader(http.StatusNoContent)
	})
	addr := os.Getenv("HTTP_ADDR")

	if addr == "" {
		addr = "127.0.0.1:8080"
	}

	server := &http.Server{
		Addr:              addr,
		Handler:           authenticate(token, mux),
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    8 << 10,
	}
	nodeDone := make(chan error, 1)
	httpDone := make(chan error, 1)
	go func() { nodeDone <- node.Serve(ctx) }()
	go func() { httpDone <- server.ListenAndServe() }()
	var result error
	nodeFinished := false
	httpFinished := false

	select {
	case <-ctx.Done():
	case result = <-nodeDone:
		nodeFinished = true
	case result = <-httpDone:
		httpFinished = true
	}

	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), 15*time.Second)
	defer stop()

	if err := server.Shutdown(shutdown); err != nil {
		_ = server.Close()
		result = errors.Join(result, err)
	}

	if !nodeFinished {
		if e := <-nodeDone; result == nil {
			result = e
		}
	}

	if !httpFinished {
		if e := <-httpDone; result == nil && !errors.Is(e, http.ErrServerClosed) {
			result = e
		}
	}

	if errors.Is(result, http.ErrServerClosed) {
		return nil
	}

	return result
}

func authenticate(token string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		actual, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")

		if len(r.Header.Values("Authorization")) != 1 || !ok ||
			subtle.ConstantTimeCompare([]byte(actual), []byte(token)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)

			return
		}

		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func loadAuth(service string) (security.Authenticator, error) {
	privateRaw, err := os.ReadFile(os.Getenv("RELAY_KEY_FILE"))
	if err != nil {
		return nil, err
	}

	private, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(privateRaw)))
	if err != nil {
		return nil, err
	}

	raw, err := os.ReadFile(os.Getenv("RELAY_TRUSTED_FILE"))
	if err != nil {
		return nil, err
	}

	var trusted map[string]map[string]ed25519.PublicKey

	if err := json.Unmarshal(raw, &trusted); err != nil {
		return nil, fmt.Errorf("decode trusted public keys: %w", err)
	}

	for _, step := range contracts.Payment.Definition().Nodes {
		peer := step.Operation.Service

		if len(trusted[peer]) == 0 {
			return nil, fmt.Errorf("missing trusted public key for %s", peer)
		}
	}

	keyID := os.Getenv("RELAY_KEY_ID")

	if keyID == "" || trusted[service][keyID] == nil {
		return nil, errors.New("RELAY_KEY_ID must select a trusted key for this service")
	}

	return security.NewEd25519(service, keyID, ed25519.PrivateKey(private), trusted)
}
