// Package worker connects each calculation service to PostgreSQL and Redis.
package worker

import (
	"context"
	"database/sql"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/hibiken/asynq"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stremovskyy/relay"
	relayasynq "github.com/stremovskyy/relay/adapters/asynq"
	"github.com/stremovskyy/relay/examples/distributed/contracts"
	"github.com/stremovskyy/relay/security"
	"github.com/stremovskyy/relay/store/sqlstore"
)

// Serve runs a single service until the process receives a shutdown signal.
func Serve(service *relay.Service, workflow relay.Definition) error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}

	defer db.Close()

	journal, err := sqlstore.New(db, sqlstore.PostgreSQL)
	if err != nil {
		return err
	}

	namespace := os.Getenv("RELAY_NAMESPACE")
	redis := asynq.RedisClientOpt{Addr: os.Getenv("REDIS_ADDR")}
	client := asynq.NewClient(redis)
	defer client.Close()

	queue, err := relayasynq.Queue(namespace, service.Name)
	if err != nil {
		return err
	}

	server := asynq.NewServer(redis, asynq.Config{
		Queues:            map[string]int{queue: 1},
		Concurrency:       1,
		TaskCheckInterval: 100 * time.Millisecond,
		LogLevel:          asynq.WarnLevel,
	})
	transport, err := relayasynq.NewWithServer(client, server, relayasynq.Config{
		Namespace: namespace,
		Service:   service.Name,
	})
	if err != nil {
		return err
	}

	key, err := os.ReadFile("/keys/hmac")
	if err != nil {
		return err
	}

	auth, err := security.NewHMAC(service.Name, "demo", key, map[string]map[string][]byte{
		contracts.SquareService: {"demo": key},
		contracts.SumService:    {"demo": key},
	})
	if err != nil {
		return err
	}

	node, err := relay.NewNode(relay.Config{
		Namespace:   namespace,
		Store:       journal,
		Transport:   transport,
		Auth:        auth,
		Concurrency: 1,
	}).Service(service).Workflow(workflow).Build()
	if err != nil {
		return err
	}

	return node.Serve(ctx)
}
