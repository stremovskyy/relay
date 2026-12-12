package main

import (
	"context"
	"log"
	"os"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/genesis"
	"github.com/stremovskyy/relay/examples/genesis/model"
	"github.com/stremovskyy/relay/examples/genesis/snapshots"
	"github.com/stremovskyy/relay/examples/infra/chaos"
	"github.com/stremovskyy/relay/examples/infra/worker"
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
	genesis.Compute.On(service).Bind(chaos.Wrap(local.compute))

	// Each replica claims one block at a time from the shared journal.
	return worker.ServeWith(service, 1, 3*time.Millisecond)
}

type solver struct {
	name   string
	cache  *redis.Client
	mu     sync.Mutex
	digest string
	tree   *model.Tree
}

// A replica only needs one download for all its blocks of the same frame.
func (s *solver) snapshot(ctx context.Context, ref genesis.TreeRef) (*model.Tree, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.tree == nil || s.digest != ref.Digest {
		tree, err := snapshots.LoadTree(ctx, s.cache, ref)
		if err != nil {
			return nil, err
		}

		s.digest, s.tree = ref.Digest, tree
	}

	return s.tree, nil
}

func (s *solver) compute(call relay.Call, b genesis.Block) (genesis.Result, error) {
	tree, err := s.snapshot(call.Context(), b.Tree)
	if err != nil {
		return genesis.Result{}, err
	}

	if b.Start < 0 || b.End <= b.Start || b.End > len(tree.Points) {
		return genesis.Result{}, relay.Reject("invalid_block")
	}

	a, terms := tree.Forces(b.Start, b.End, model.Theta)

	result, err := genesis.NewResult(b, s.name, a, terms)
	if err != nil {
		return genesis.Result{}, err
	}

	return snapshots.PublishResult(call.Context(), s.cache, result)
}
