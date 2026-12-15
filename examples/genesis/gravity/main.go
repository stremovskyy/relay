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
	name, err := os.Hostname()
	if err != nil {
		return err
	}

	cache := redis.NewClient(&redis.Options{Addr: os.Getenv("REDIS_ADDR")})
	defer cache.Close()

	local := solver{name: name, cache: cache}
	service := relay.NewService(contracts.Gravity)
	contracts.Compute.On(service).Bind(chaos.Wrap(func(call relay.Call, block genesis.Block) (genesis.Result, error) {
		result, err := local.compute(call.Context(), block)

		return result, contracts.Failure(err)
	}))

	// Each replica claims one block at a time from the shared journal.
	return worker.ServeWith(service, 1, 3*time.Millisecond)
}
