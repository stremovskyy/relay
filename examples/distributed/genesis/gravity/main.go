package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/distributed/genesis"
	"github.com/stremovskyy/relay/examples/distributed/genesis/model"
	"github.com/stremovskyy/relay/examples/distributed/worker"
)

func main() {
	if err := serve(); err != nil {
		log.Fatal(err)
	}
}

func serve() error {
	name, err := os.Hostname()
	if err != nil {
		return err
	}

	cache := redis.NewClient(&redis.Options{Addr: os.Getenv("REDIS_ADDR")})
	defer cache.Close()

	local := solver{name: name, cache: cache}
	service := relay.NewService(genesis.Gravity)
	genesis.Compute.On(service).Bind(local.compute)

	node, _, closeConnections, err := worker.Connect(service, 2, 12*time.Millisecond)
	if err != nil {
		return err
	}

	defer closeConnections()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	return node.Serve(ctx)
}

type solver struct {
	name   string
	cache  *redis.Client
	mu     sync.Mutex
	digest string
	bodies []model.Body
}

// A replica only needs one download for all its blocks of the same frame.
func (s *solver) snapshot(ctx context.Context, digest string) ([]model.Body, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.digest != digest {
		bodies, err := genesis.Load(ctx, s.cache, digest)
		if err != nil {
			return nil, err
		}

		s.digest, s.bodies = digest, bodies
	}

	return s.bodies, nil
}

func (s *solver) compute(call relay.Call, b genesis.Block) (genesis.Result, error) {
	bodies, err := s.snapshot(call.Context(), b.Digest)
	if err != nil {
		return genesis.Result{}, err
	}

	if b.Start < 0 || b.End <= b.Start || b.End > len(bodies) {
		return genesis.Result{}, relay.Reject("invalid_block")
	}

	return genesis.Result{Block: b, Worker: s.name, Acceleration: model.Forces(bodies, b.Start, b.End)}, nil
}
