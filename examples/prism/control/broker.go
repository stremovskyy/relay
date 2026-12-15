// Package control uses the demo broker to interrupt work between packets.
// MySQL remains authoritative for admission and committing finished tiles.
package control

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

type Broker struct{ *redis.Client }

func Open() Broker {
	return Broker{redis.NewClient(&redis.Options{Addr: os.Getenv("REDIS_ADDR")})}
}

func key(frame int64) string { return fmt.Sprintf("prism:stop:%d", frame) }

func (s Broker) Stop(ctx context.Context, frame int64) error {
	return s.Set(ctx, key(frame), 1, 2*time.Hour).Err()
}

func (s Broker) Check(ctx context.Context, frame int64) (bool, error) {
	n, err := s.Exists(ctx, key(frame)).Result()

	return n != 0, err
}

// Watch interrupts both local computation and waits for child runs.
// The caller releases the watcher before returning from the handler.
func (b Broker) Watch(parent context.Context, frame int64, deadline time.Time) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithDeadline(parent, deadline)
	done := make(chan struct{})
	go func() {
		defer close(done)

		b.watch(ctx, frame, cancel)
	}()

	return ctx, func() {
		cancel()
		<-done
	}
}

func (b Broker) watch(ctx context.Context, frame int64, cancel context.CancelFunc) {
	ticker := time.NewTicker(300 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if stopped, _ := b.Check(ctx, frame); stopped {
				cancel()

				return
			}
		}
	}
}

func progressKey(frame int64, tile, channel int) string {
	return fmt.Sprintf("prism:packet:%d:%d:%d", frame, tile, channel)
}

// Report replaces the latest sample for a band, including on retries.
func (b Broker) Report(ctx context.Context, frame int64, tile, channel, packets int) {
	_ = b.Set(ctx, progressKey(frame, tile, channel), packets, 30*time.Second).Err()
}

func (b Broker) Pending(ctx context.Context, frame int64, tiles []int) int {
	if len(tiles) == 0 {
		return 0
	}

	keys := make([]string, 0, len(tiles)*3)

	for _, tile := range tiles {
		for c := range 3 {
			keys = append(keys, progressKey(frame, tile, c))
		}
	}

	values, err := b.MGet(ctx, keys...).Result()
	if err != nil {
		return 0
	}

	total := 0

	for _, value := range values {
		if s, ok := value.(string); ok {
			n, _ := strconv.Atoi(s)
			total += n
		}
	}

	return total
}
