package local

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/hibiken/asynq"
	"github.com/stremovskyy/relay"
	relayasynq "github.com/stremovskyy/relay/adapters/asynq"
	"github.com/stremovskyy/relay/security"
	"github.com/stremovskyy/relay/store/sqlstore"
)

func queueNamespace(name string, once bool) (string, error) {
	if configured := os.Getenv("RELAY_NAMESPACE"); configured != "" {
		name = configured
	}

	if once && *Service == "" && !*Client && !*check && *Key == "" {
		// Validate the entire prefix before reserving room for the random suffix.
		if _, err := relayasynq.Queue(name, "worker"); err != nil {
			return "", err
		}

		name = name[:min(51, len(name))] + "-" + rand.Text()[:12]
	}

	return name, nil
}

func journal(ctx context.Context, db *sql.DB) (*sqlstore.Store, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	store, err := sqlstore.New(db, sqlstore.MySQL)
	if err != nil {
		return nil, err
	}

	if err := store.Check(ctx); err != nil {
		return nil, fmt.Errorf("check MySQL journal (run make setup): %w", err)
	}

	return store, nil
}

func workers(
	ctx context.Context,
	cfg relay.Config,
	services []relay.Service,
	only string,
	request func(context.Context) error,
) error {
	redis, err := asynq.ParseRedisURI(os.Getenv("REDIS_URL"))
	if err != nil {
		return errors.New("invalid REDIS_URL")
	}

	client := asynq.NewClient(redis)
	defer client.Close()

	if err := client.Ping(); err != nil {
		return fmt.Errorf("redis connection failed: %w", err)
	}

	// The local services share one HMAC key.
	secret := []byte(os.Getenv("RELAY_HMAC_KEY"))
	trusted := make(map[string]map[string][]byte)

	for _, step := range cfg.Definitions[0].Definition().Nodes {
		trusted[step.Operation.Service] = map[string][]byte{"local": secret}
	}

	ctx, stop := context.WithCancelCause(ctx)
	var group sync.WaitGroup
	defer group.Wait()
	defer stop(nil)

	for _, svc := range services {
		if only != "" && svc.Name != only {
			continue
		}

		cfg.Service = svc.Name
		cfg.Auth, err = security.NewHMAC(svc.Name, "local", secret, trusted)
		if err != nil {
			return err
		}

		queue, err := relayasynq.Queue(cfg.Namespace, svc.Name)
		if err != nil {
			return err
		}

		if *check {
			fmt.Println("MySQL, journal, Redis and signing configuration OK")

			return nil
		}

		server := asynq.NewServer(redis, asynq.Config{
			Concurrency: 8, Queues: map[string]int{queue: 1}, LogLevel: asynq.WarnLevel,
			TaskCheckInterval: 250 * time.Millisecond, ShutdownTimeout: 5 * time.Second,
			BaseContext: func() context.Context { return ctx },
		})
		cfg.Transport, err = relayasynq.NewWithServer(
			client,
			server,
			relayasynq.Config{Namespace: cfg.Namespace, Service: svc.Name},
		)
		if err != nil {
			return err
		}

		node, err := relay.New(cfg, svc)
		if err != nil {
			return err
		}

		if only != "" {
			return node.Serve(ctx)
		}

		group.Go(func() {
			if err := node.Serve(ctx); err != nil {
				stop(fmt.Errorf("%s worker: %w", svc.Name, err))
			}
		})
	}

	if only != "" {
		return fmt.Errorf("unknown service %q", only)
	}

	err = request(ctx)

	if cause := context.Cause(ctx); cause != nil {
		return cause
	}

	return err
}
