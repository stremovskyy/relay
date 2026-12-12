package main

import (
	"log"
	"os"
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
	cache := redis.NewClient(&redis.Options{Addr: os.Getenv("REDIS_ADDR")})
	defer cache.Close()

	service := relay.NewService(genesis.Tree)
	genesis.BuildTree.On(service).Bind(chaos.Wrap(func(call relay.Call, s genesis.Snapshot) ([]genesis.Block, error) {
		if s.BlockSize < 1 {
			return nil, relay.Reject("invalid_block_size")
		}

		ctx := call.Context()
		bodies, err := snapshots.Load(ctx, cache, s.Digest)
		if err != nil {
			return nil, err
		}

		ref, err := snapshots.PublishTree(ctx, cache, s.Digest, model.Build(bodies))
		if err != nil {
			return nil, err
		}

		return s.Blocks(ref), nil
	}))

	return worker.ServeWith(service, 1, 12*time.Millisecond)
}
