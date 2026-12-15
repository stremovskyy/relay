package main

import (
	"context"
	"sync"

	"github.com/redis/go-redis/v9"
	"github.com/stremovskyy/relay/examples/genesis"
	"github.com/stremovskyy/relay/examples/genesis/model"
	"github.com/stremovskyy/relay/examples/genesis/snapshots"
)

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

func (s *solver) compute(ctx context.Context, b genesis.Block) (genesis.Result, error) {
	tree, err := s.snapshot(ctx, b.Tree)
	if err != nil {
		return genesis.Result{}, err
	}

	if b.Start < 0 || b.End <= b.Start || b.End > len(tree.Points) {
		return genesis.Result{}, genesis.Invalid("invalid_block")
	}

	a, terms := tree.Forces(b.Start, b.End, model.Theta)

	result, err := genesis.NewResult(b, s.name, a, terms)
	if err != nil {
		return genesis.Result{}, err
	}

	return snapshots.PublishResult(ctx, s.cache, result)
}
