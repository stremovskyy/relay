// Package local provides the actual MySQL and Redis connections for the examples.
package local

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/internal/env"
)

var (
	Service = flag.String("service", "", "run only this worker")
	Client  = flag.Bool("client", false, "use separate workers and print a JSON snapshot")
	check   = flag.Bool("check", false, "verify MySQL, Redis and signing configuration")
	Key     = flag.String("key", "", "reuse a request key with identical input")
	file    = flag.String("env-file", os.Getenv("RELAY_ENV_FILE"), "path to examples/.env")
)

// Parse loads the environment before a service reads its own settings.
func Parse() {
	flag.Parse()

	if err := load(); err != nil {
		log.Fatal(err)
	}
}

func load() error {
	if flag.NArg() != 0 || (*Client && (*Service != "" || *check)) {
		return errors.New("use either -client or -service NAME")
	}

	if _, err := env.Load(*file); err != nil {
		return err
	}

	if *Client {
		return env.Require("MYSQL_DSN")
	}

	return env.Require("MYSQL_DSN", "REDIS_URL", "RELAY_HMAC_KEY")
}

type Request func(context.Context, *relay.Node, relay.Key) error

// RunOnce isolates an unkeyed launch from queues left by previous examples.
// Explicit keys and separate processes need a stable namespace for replay.
func RunOnce(namespace string, definition relay.Definition, request Request, services ...relay.Service) {
	if err := run(namespace, true, definition, request, services); err != nil {
		log.Fatal(err)
	}
}

// Run starts the supplied workers together. The first service accepts the request.
func Run(namespace string, definition relay.Definition, request Request, services ...relay.Service) {
	if err := run(namespace, false, definition, request, services); err != nil {
		log.Fatal(err)
	}
}

func run(namespace string, once bool, definition relay.Definition, request Request, services []relay.Service) error {
	if len(services) == 0 || (*Service == "" && request == nil) {
		return errors.New("missing example service or request")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := sql.Open("mysql", os.Getenv("MYSQL_DSN"))
	if err != nil {
		return err
	}

	defer db.Close()

	store, err := journal(ctx, db)
	if err != nil {
		return err
	}

	name, err := queueNamespace(namespace, once)
	if err != nil {
		return err
	}

	cfg := relay.Config{
		Namespace:   name,
		Service:     services[0].Name,
		Store:       store,
		Definitions: []relay.Definition{definition},
	}

	submit := func(ctx context.Context) error {
		node, err := relay.NewClient(cfg)
		if err != nil {
			return err
		}

		id := relay.Key{Tenant: os.Getenv("RELAY_TENANT"), Value: *Key}

		if id.Tenant == "" {
			id.Tenant = "example"
		}

		if id.Value == "" {
			id.Value = rand.Text()
		}

		ctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()

		return request(ctx, node, id)
	}

	if *Client {
		return submit(ctx)
	}

	return workers(ctx, cfg, services, *Service, submit)
}

// Print keeps the one-shot output short. Multi-process checks also need the run ID and steps.
func Print[T any](ctx context.Context, run relay.Run[T], result any) error {
	if !*Client {
		fmt.Println(result)

		return nil
	}

	return Snapshot(ctx, run)
}

func Snapshot[T any](ctx context.Context, run relay.Run[T]) error {
	snapshot, err := run.Snapshot(ctx)
	if err != nil {
		return err
	}

	return json.NewEncoder(os.Stdout).Encode(snapshot)
}
