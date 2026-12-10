package relay

import (
	"errors"
	"log/slog"
	"time"

	"github.com/stremovskyy/relay/internal/routing"
	"github.com/stremovskyy/relay/security"
	"github.com/stremovskyy/relay/store"
)

// Config identifies one service in a namespace. [NewNode] and [NewClient] copy it.
// Zero limits and durations select the defaults below.
type Config struct {
	Namespace         string
	Service           string                 // Optional for NewNode with a single service.
	Store             store.Store            // Shared writer journal for all replicas of this service.
	Transport         Transport              // Required for workers.
	Auth              security.Authenticator // Signs and verifies service messages.
	UnsafeDevelopment bool                   // Permits unauthenticated workers in tests only.
	Definitions       []Definition           // Caller plans needed for new and pending runs.

	Logger      *slog.Logger
	Observer    Observer
	Propagation Propagation

	TenantConcurrency int           // Shared active handler limit per service and tenant. Zero disables admission control.
	Concurrency       int           // Worker slots across runs, default 8.
	ResultBatchDelay  time.Duration // Collect independent results for up to this long. Zero commits immediately.
	PollInterval      time.Duration // Journal scan interval, default 100 ms.
	Lease             time.Duration // Renewable ownership interval, default 30 s.
	DrainTimeout      time.Duration // Grace for in-flight handlers after Serve stops claiming. Zero cancels immediately.
	AttemptTimeout    time.Duration // Per-handler context timeout, default 20 s.
	RetryMin          time.Duration // Initial backoff before jitter, default 1 s.
	RetryMax          time.Duration // Maximum retry delay, default 1 min.
	MaxAttempts       int           // Attempts per step excluding managed waits, default 100.
	MaxFanout         int           // Total items per Each, default 256.
	MaxMessageBytes   int           // Envelope limit, default 4 MiB.
	MaxStateBytes     int           // Journal record size limit, default 32 MiB.
}

func (c *Config) prepare(clientOnly bool) error {
	if !routing.ValidIdentifier(c.Namespace) || !routing.ValidIdentifier(c.Service) {
		return errors.New("relay: valid Namespace and Service are required")
	}

	if nilLike(c.Store) {
		return errors.New("relay: Store is required")
	}

	if !clientOnly && nilLike(c.Transport) {
		return errors.New("relay: Transport is required")
	}

	if nilLike(c.Auth) {
		c.Auth = nil
	}

	if nilLike(c.Observer) {
		c.Observer = nil
	}

	if nilLike(c.Propagation) {
		c.Propagation = nil
	}

	if c.Auth == nil && !c.UnsafeDevelopment && !clientOnly {
		return errors.New("relay: protocol authentication required (UnsafeDevelopment is tests-only)")
	}

	if c.Logger == nil {
		c.Logger = slog.Default()
	}

	setDefault(&c.Concurrency, 8)
	setDefault(&c.PollInterval, 100*time.Millisecond)
	setDefault(&c.Lease, 30*time.Second)
	setDefault(&c.AttemptTimeout, 20*time.Second)
	setDefault(&c.RetryMin, time.Second)
	setDefault(&c.RetryMax, time.Minute)
	setDefault(&c.MaxAttempts, 100)
	setDefault(&c.MaxFanout, 256)
	setDefault(&c.MaxMessageBytes, 4<<20)
	setDefault(&c.MaxStateBytes, 32<<20)

	if c.TenantConcurrency < 0 || c.TenantConcurrency > 1024 {
		return errors.New("relay: invalid tenant concurrency")
	}

	if !clientOnly && c.TenantConcurrency > 0 {
		if _, ok := c.Store.(store.TenantSlots); !ok {
			return errors.New("relay: tenant concurrency requires a store with tenant slots")
		}
	}

	if c.Concurrency < 1 || c.Concurrency > 1024 || c.PollInterval <= 0 || c.Lease < 30*time.Millisecond ||
		c.ResultBatchDelay < 0 || c.ResultBatchDelay > c.Lease/3 ||
		c.DrainTimeout < 0 || c.AttemptTimeout <= 0 ||
		c.RetryMin <= 0 ||
		c.RetryMax < c.RetryMin ||
		c.MaxAttempts < 1 ||
		c.MaxFanout < 1 ||
		c.MaxMessageBytes < 1024 ||
		c.MaxStateBytes < c.MaxMessageBytes {
		return errors.New("relay: invalid runtime limits")
	}

	return nil
}

func setDefault[T int | time.Duration](value *T, fallback T) {
	if *value == 0 {
		*value = fallback
	}
}
