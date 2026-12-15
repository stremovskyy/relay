package main

import (
	"log"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/genesis"
	"github.com/stremovskyy/relay/examples/genesis/contracts"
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

	service := relay.NewService(contracts.Tree)
	contracts.BuildTree.On(service).Bind(chaos.Wrap(func(call relay.Call, s genesis.Snapshot) ([]genesis.Block, error) {
		blocks, err := build(call.Context(), cache, s)

		return blocks, contracts.Failure(err)
	}))

	return worker.ServeWith(service, 1, 12*time.Millisecond)
}
