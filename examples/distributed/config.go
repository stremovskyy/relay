package main

import (
	"database/sql"
	"os"
	"time"

	"github.com/hibiken/asynq"
	"github.com/stremovskyy/relay"
	relayasynq "github.com/stremovskyy/relay/adapters/asynq"
	"github.com/stremovskyy/relay/security"
	"github.com/stremovskyy/relay/store/sqlstore"
)

const namespace = "math"

var redis = asynq.RedisClientOpt{Addr: "redis:6379"}

func workerConfig(service string, db *sql.DB, client *asynq.Client) (relay.Config, error) {
	journal, err := sqlstore.New(db, sqlstore.PostgreSQL)
	if err != nil {
		return relay.Config{}, err
	}

	queue, err := relayasynq.Queue(namespace, service)
	if err != nil {
		return relay.Config{}, err
	}

	server := asynq.NewServer(redis, asynq.Config{
		Queues:            map[string]int{queue: 1},
		Concurrency:       1,
		TaskCheckInterval: 100 * time.Millisecond,
		LogLevel:          asynq.WarnLevel,
	})
	transport, err := relayasynq.NewWithServer(client, server, relayasynq.Config{
		Namespace: namespace,
		Service:   service,
	})
	if err != nil {
		return relay.Config{}, err
	}

	key, err := os.ReadFile("/keys/hmac")
	if err != nil {
		return relay.Config{}, err
	}

	auth, err := security.NewHMAC(service, "demo", key, map[string]map[string][]byte{
		"square": {"demo": key},
		"sum":    {"demo": key},
	})
	if err != nil {
		return relay.Config{}, err
	}

	return relay.Config{
		Namespace:   namespace,
		Store:       journal,
		Transport:   transport,
		Auth:        auth,
		Concurrency: 1,
	}, nil
}
