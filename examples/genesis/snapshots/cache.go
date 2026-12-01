// Package snapshots stores short-lived, immutable simulation inputs in Redis.
package snapshots

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/genesis"
	"github.com/stremovskyy/relay/examples/genesis/model"
)

// Publish stores the immutable input for one step. The caller can
// always republish it from its MySQL checkpoint.
func Publish(ctx context.Context, cache *redis.Client, raw []byte) (string, error) {
	id := digest(raw)

	return id, cache.Set(ctx, "genesis:frame:"+id, raw, time.Minute).Err()
}

// Load verifies the stored bytes against the digest in the signed command.
func Load(ctx context.Context, cache *redis.Client, id string) ([]model.Body, error) {
	raw, err := cache.Get(ctx, "genesis:frame:"+id).Bytes()
	if err != nil {
		return nil, relay.Retry("frame_unavailable", time.Second)
	}

	size := binary.Size(model.Body{})

	if len(raw)%size != 0 || digest(raw) != id {
		return nil, relay.Reject("invalid_frame")
	}

	bodies := make([]model.Body, len(raw)/size)
	_, err = binary.Decode(raw, binary.LittleEndian, bodies)

	return bodies, err
}

// The key is predictable from the checkpoint, even when Redis has lost
// the original reply. The signed block also carries the hash of the tree.
func treeKey(frame string) string { return "genesis:tree:" + frame }

// KeepTree extends the lifetime only while the caller is still using
// this frame. A false result tells the caller to rebuild an evicted tree.
func KeepTree(ctx context.Context, cache *redis.Client, frame string) (bool, error) {
	return cache.Expire(ctx, treeKey(frame), time.Minute).Result()
}

func PublishTree(ctx context.Context, cache *redis.Client, frame string, tree *model.Tree) (genesis.TreeRef, error) {
	raw, err := encodeTree(tree)
	if err != nil {
		return genesis.TreeRef{}, err
	}

	ref := genesis.TreeRef{Frame: frame, Digest: digest(raw), Stars: len(tree.Points), Nodes: len(tree.Cells)}

	return ref, cache.Set(ctx, treeKey(frame), raw, time.Minute).Err()
}

func LoadTree(ctx context.Context, cache *redis.Client, ref genesis.TreeRef) (*model.Tree, error) {
	raw, err := cache.Get(ctx, treeKey(ref.Frame)).Bytes()
	if err != nil {
		return nil, relay.Retry("tree_unavailable", time.Second)
	}

	return decodeTree(raw, ref)
}

func encodeTree(tree *model.Tree) ([]byte, error) {
	raw := make([]byte, 0, binary.Size(tree.Cells)+binary.Size(tree.Points)+binary.Size(tree.Rank))

	for _, part := range []any{tree.Cells, tree.Points, tree.Rank} {
		var err error
		raw, err = binary.Append(raw, binary.LittleEndian, part)
		if err != nil {
			return nil, err
		}
	}

	return raw, nil
}

func decodeTree(raw []byte, ref genesis.TreeRef) (*model.Tree, error) {
	cellSize := binary.Size(model.Cell{})
	starSize := binary.Size(model.Point{}) + binary.Size(uint32(0))

	if ref.Stars < 1 || ref.Nodes < 1 || ref.Nodes > len(raw)/cellSize || ref.Stars > len(raw)/starSize ||
		len(raw) != ref.Nodes*cellSize+ref.Stars*starSize || digest(raw) != ref.Digest {
		return nil, relay.Reject("invalid_tree")
	}

	tree := &model.Tree{
		Cells:  make([]model.Cell, ref.Nodes),
		Points: make([]model.Point, ref.Stars),
		Rank:   make([]uint32, ref.Stars),
	}

	for _, part := range []any{tree.Cells, tree.Points, tree.Rank} {
		n, err := binary.Decode(raw, binary.LittleEndian, part)
		if err != nil {
			return nil, err
		}

		raw = raw[n:]
	}

	return tree, nil
}

func digest(raw []byte) string { return fmt.Sprintf("%x", sha256.Sum256(raw)) }

// A page of 256 inline blocks must fit the workflow result budget even
// after base64 encoding. Larger vectors travel once under a signed digest.
func PublishResult(ctx context.Context, cache *redis.Client, result genesis.Result) (genesis.Result, error) {
	if len(result.Acceleration) <= 6<<10 {
		return result, nil
	}

	result.Digest = digest(result.Acceleration)
	err := cache.Set(ctx, "genesis:acceleration:"+result.Digest, result.Acceleration, time.Minute).Err()
	if err != nil {
		return genesis.Result{}, relay.Retry("acceleration_cache_unavailable", time.Second)
	}

	result.Acceleration = nil

	return result, nil
}

// Resolve verifies every external block before the caller commits a page.
// An eviction is recoverable because the input tree is immutable.
func Resolve(ctx context.Context, cache *redis.Client, parts []genesis.Result) ([]genesis.Block, error) {
	var keys []string

	for _, p := range parts {
		if p.Digest != "" {
			keys = append(keys, "genesis:acceleration:"+p.Digest)
		}
	}

	if len(keys) == 0 {
		return nil, nil
	}

	values, err := cache.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}

	var missing []genesis.Block

	for i, p := range parts {
		if p.Digest == "" {
			continue
		}

		raw, ok := values[0].(string)
		values = values[1:]

		if !ok || digest([]byte(raw)) != p.Digest {
			missing = append(missing, p.Block)
			continue
		}

		parts[i].Acceleration = []byte(raw)
	}

	return missing, nil
}
