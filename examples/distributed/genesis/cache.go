package genesis

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/distributed/genesis/model"
)

func encode(bodies []model.Body) ([]byte, string, error) {
	raw := make([]byte, binary.Size(bodies))

	if _, err := binary.Encode(raw, binary.LittleEndian, bodies); err != nil {
		return nil, "", err
	}

	return raw, fmt.Sprintf("%x", sha256.Sum256(raw)), nil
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

	if len(raw)%size != 0 || fmt.Sprintf("%x", sha256.Sum256(raw)) != id {
		return nil, relay.Reject("invalid_frame")
	}

	bodies := make([]model.Body, len(raw)/size)
	_, err = binary.Decode(raw, binary.LittleEndian, bodies)

	return bodies, err
}
