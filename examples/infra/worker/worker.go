// Package worker connects each node to its MySQL journal and Redis queue.
package worker

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/hibiken/asynq"
	"github.com/stremovskyy/relay"
	relayasynq "github.com/stremovskyy/relay/adapters/asynq"
	"github.com/stremovskyy/relay/security"
	"github.com/stremovskyy/relay/store/sqlstore"
)

// Serve runs a single service until the process receives a shutdown signal.
func Serve(service *relay.Service) error {
	return ServeWith(service, 1, 100*time.Millisecond)
}

// ServeWith configures worker concurrency and queue polling.
func ServeWith(service *relay.Service, slots int, poll time.Duration) error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	node, _, closeConnections, err := Connect(service, slots, poll)
	if err != nil {
		return err
	}

	defer closeConnections()

	return node.Serve(ctx)
}

// Open connects one service. The caller registers its workflow after opening the node.
func Open(service *relay.Service) (*relay.Node, func(), error) {
	node, _, closeConnections, err := Connect(service, 1, 100*time.Millisecond)

	return node, closeConnections, err
}

// Connect also exposes the service's database for application checkpoints.
func Connect(service *relay.Service, slots int, poll time.Duration) (*relay.Node, *sql.DB, func(), error) {
	dsn, err := os.ReadFile("/run/relay/mysql.dsn")
	if err != nil {
		return nil, nil, nil, err
	}

	// init.sh writes a bare DSN. Avoid preparing each one-shot journal query.
	db, err := sql.Open("mysql", string(dsn)+"?interpolateParams=true")
	if err != nil {
		return nil, nil, nil, err
	}

	db.SetMaxIdleConns(min(12, max(4, slots)))
	db.SetConnMaxIdleTime(time.Minute)

	redis := asynq.RedisClientOpt{Addr: os.Getenv("REDIS_ADDR")}
	client := asynq.NewClient(redis)
	closeConnections := func() {
		client.Close()
		db.Close()
	}

	config, err := configure(service.Name, db, redis, client, slots, poll)
	if err != nil {
		closeConnections()

		return nil, nil, nil, err
	}

	node, err := relay.NewNode(config).Service(service).Build()
	if err != nil {
		closeConnections()

		return nil, nil, nil, err
	}

	return node, db, closeConnections, nil
}

func configure(
	service string,
	db *sql.DB,
	redis asynq.RedisClientOpt,
	client *asynq.Client,
	slots int,
	poll time.Duration,
) (relay.Config, error) {
	journal, err := sqlstore.New(db, sqlstore.MySQL)
	if err != nil {
		return relay.Config{}, err
	}

	namespace := os.Getenv("RELAY_NAMESPACE")
	queue, err := relayasynq.Queue(namespace, service)
	if err != nil {
		return relay.Config{}, err
	}

	server := asynq.NewServer(redis, asynq.Config{
		Queues:            map[string]int{queue: 1},
		Concurrency:       slots,
		TaskCheckInterval: poll,
		LogLevel:          asynq.WarnLevel,
	})
	transport, err := relayasynq.NewWithServer(client, server, relayasynq.Config{
		Namespace: namespace,
		Service:   service,
	})
	if err != nil {
		return relay.Config{}, err
	}

	auth, err := signingIdentity(service)
	if err != nil {
		return relay.Config{}, err
	}

	return relay.Config{
		Namespace:        namespace,
		Store:            journal,
		Transport:        transport,
		Auth:             auth,
		Concurrency:      slots,
		ResultBatchDelay: 250 * time.Microsecond,
		// Local commits wake Relay immediately. Scans also catch work
		// scheduled for later or left by another replica.
		PollInterval: max(poll, 50*time.Millisecond),
	}, nil
}

// relaykeys writes one base64 private key per service and a shared public keyring.
func signingIdentity(service string) (*security.Ed25519, error) {
	encoded, err := os.ReadFile("/run/secrets/private.key")
	if err != nil {
		return nil, err
	}

	private, err := base64.StdEncoding.DecodeString(string(encoded))
	if err != nil {
		return nil, err
	}

	data, err := os.ReadFile("/run/secrets/trusted.json")
	if err != nil {
		return nil, err
	}

	var trusted map[string]map[string]ed25519.PublicKey

	if err := json.Unmarshal(data, &trusted); err != nil {
		return nil, err
	}

	return security.NewEd25519(service, "dev-1", private, trusted)
}
