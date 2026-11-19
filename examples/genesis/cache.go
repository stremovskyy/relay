package genesis

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/genesis/model"
)

func encode(bodies []model.Body) ([]byte, string, error) {
	raw := make([]byte, binary.Size(bodies))

	if _, err := binary.Encode(raw, binary.LittleEndian, bodies); err != nil {
		return nil, "", err
	}

	return raw, digest(raw), nil
}

// Publish stores an immutable input with a short TTL. The caller can
// always republish it from its MySQL checkpoint.
func Publish(ctx context.Context, cache *redis.Client, bodies []model.Body) (string, error) {
	raw, id, err := encode(bodies)
	if err != nil {
		return "", err
	}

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
func TreeKey(frame string) string { return "genesis:tree:" + frame }

func PublishTree(ctx context.Context, cache *redis.Client, frame string, tree *model.Tree) (TreeRef, error) {
	raw, err := encodeTree(tree)
	if err != nil {
		return TreeRef{}, err
	}
	ref := TreeRef{Frame: frame, Digest: digest(raw), Stars: len(tree.Points), Nodes: len(tree.Cells)}
	return ref, cache.Set(ctx, TreeKey(frame), raw, time.Minute).Err()
}

func LoadTree(ctx context.Context, cache *redis.Client, ref TreeRef) (*model.Tree, error) {
	raw, err := cache.Get(ctx, TreeKey(ref.Frame)).Bytes()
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

func decodeTree(raw []byte, ref TreeRef) (*model.Tree, error) {
	cellSize := binary.Size(model.Cell{})
	starSize := binary.Size(model.Point{}) + binary.Size(uint32(0))
	if ref.Stars < 1 || ref.Nodes < 1 || ref.Nodes > len(raw)/cellSize || ref.Stars > len(raw)/starSize ||
		len(raw) != ref.Nodes*cellSize+ref.Stars*starSize || digest(raw) != ref.Digest {
		return nil, relay.Reject("invalid_tree")
	}

	tree := &model.Tree{Cells: make([]model.Cell, ref.Nodes), Points: make([]model.Point, ref.Stars), Rank: make([]uint32, ref.Stars)}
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
