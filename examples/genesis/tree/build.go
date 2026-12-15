package main

import (
	"context"

	"github.com/redis/go-redis/v9"
	"github.com/stremovskyy/relay/examples/genesis"
	"github.com/stremovskyy/relay/examples/genesis/model"
	"github.com/stremovskyy/relay/examples/genesis/snapshots"
)

func build(ctx context.Context, cache *redis.Client, s genesis.Snapshot) ([]genesis.Block, error) {
	if s.BlockSize < 1 {
		return nil, genesis.Invalid("invalid_block_size")
	}

	bodies, err := snapshots.Load(ctx, cache, s.Digest)
	if err != nil {
		return nil, err
	}

	ref, err := snapshots.PublishTree(ctx, cache, s.Digest, model.Build(bodies))
	if err != nil {
		return nil, err
	}

	return s.Blocks(ref), nil
}
