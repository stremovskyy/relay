package relay

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/stremovskyy/relay/security"
	"github.com/stremovskyy/relay/store"
)

// Observer is deliberately small. Adapters can add OpenTelemetry without
// importing it into the runtime's dependency graph. Implementations must be
// concurrent-safe, bounded, and non-panicking. Payloads are never provided.
type Observer interface {
	Attempt(context.Context, AttemptInfo) (context.Context, func(error))
}
type AttemptInfo struct {
	Namespace, Service, Workflow, Version, Run, Step, Tenant string
	Attempt                                                  int
	Compensation                                             bool
}

// Propagation carries only bounded W3C tracing headers, never arbitrary baggage.
type Propagation interface {
	Inject(context.Context) map[string]string
	Extract(context.Context, map[string]string) context.Context
}

func traceHeaders(in map[string]string) map[string]string {
	out := map[string]string{}

	for _, k := range []string{"traceparent", "tracestate"} {
		if v := in[k]; v != "" && len(v) <= 512 {
			out[k] = v
		}
	}

	return out
}

type Config struct {
	Namespace         string
	Service           string
	Store             store.Store
	Transport         Transport
	Auth              security.Authenticator
	UnsafeDevelopment bool
	Definitions       []Definition
	Logger            *slog.Logger
	Observer          Observer
	Propagation       Propagation
	Concurrency       int
	PollInterval      time.Duration
	Lease             time.Duration
	AttemptTimeout    time.Duration
	RetryMin          time.Duration
	RetryMax          time.Duration
	MaxAttempts       int
	MaxFanout         int
	MaxMessageBytes   int
	MaxStateBytes     int
}

type Node struct {
	cfg         Config
	bindings    map[string]*Binding
	definitions map[string]Manifest
	serving     atomic.Bool
	wake        chan struct{}
	clientOnly  bool

	waitMu  sync.Mutex
	waiters map[store.Key]map[chan Snapshot]struct{}
}

func New(c Config, services ...Service) (*Node, error) {
	return newNode(c, false, services...)
}

// NewClient creates a journal-backed client without business handlers or a broker
// connection. Start/StartAtomic, Wait, Status, inspection, diagnostics, Signal and recovery
// requests use the same writer database as the service runtime. A separate
// Node created with New must serve that namespace/service to execute work and
// deliver its outbox. Serve, Tick and Receive are deliberately disabled here.
// Database/API authorization remains the application's responsibility.
func NewClient(c Config) (*Node, error) {
	return newNode(c, true)
}

func newNode(c Config, clientOnly bool, services ...Service) (*Node, error) {
	if !identifier.MatchString(c.Namespace) || !identifier.MatchString(c.Service) {
		return nil, errors.New("relay: valid Namespace and Service are required")
	}

	if nilLike(c.Store) {
		return nil, errors.New("relay: Store is required")
	}

	if !clientOnly && nilLike(c.Transport) {
		return nil, errors.New("relay: Transport is required")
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
		return nil, errors.New("relay: protocol authentication required (UnsafeDevelopment is tests-only)")
	}

	if c.Logger == nil {
		c.Logger = slog.Default()
	}

	if c.Concurrency == 0 {
		c.Concurrency = 8
	}

	if c.PollInterval == 0 {
		c.PollInterval = 100 * time.Millisecond
	}

	if c.Lease == 0 {
		c.Lease = 30 * time.Second
	}

	if c.AttemptTimeout == 0 {
		c.AttemptTimeout = 20 * time.Second
	}

	if c.RetryMin == 0 {
		c.RetryMin = time.Second
	}

	if c.RetryMax == 0 {
		c.RetryMax = time.Minute
	}

	if c.MaxAttempts == 0 {
		c.MaxAttempts = 100
	}

	if c.MaxFanout == 0 {
		c.MaxFanout = 256
	}

	if c.MaxMessageBytes == 0 {
		c.MaxMessageBytes = 4 << 20
	}

	if c.MaxStateBytes == 0 {
		c.MaxStateBytes = 32 << 20
	}

	if c.Concurrency < 1 || c.Concurrency > 1024 || c.PollInterval <= 0 || c.Lease < 30*time.Millisecond ||
		c.AttemptTimeout <= 0 ||
		c.RetryMin <= 0 ||
		c.RetryMax < c.RetryMin ||
		c.MaxAttempts < 1 ||
		c.MaxFanout < 1 ||
		c.MaxMessageBytes < 1024 ||
		c.MaxStateBytes < c.MaxMessageBytes {
		return nil, errors.New("relay: invalid runtime limits")
	}

	n := &Node{
		cfg:         c,
		clientOnly:  clientOnly,
		wake:        make(chan struct{}, 1),
		bindings:    map[string]*Binding{},
		definitions: map[string]Manifest{},
	}

	for _, svc := range services {
		if svc.invalid != "" {
			return nil, fmt.Errorf("relay: %s: %s", svc.Name, svc.invalid)
		}

		if svc.Name != c.Service {
			return nil, fmt.Errorf("relay: cannot bind service %s on %s", svc.Name, c.Service)
		}

		for _, b := range svc.Bindings {
			if b.invalid != "" {
				return nil, fmt.Errorf("relay: %s", b.invalid)
			}

			if b.spec.Service != c.Service {
				return nil, errors.New("relay: binding service mismatch")
			}

			if b.spec.Atomic != (b.atomic != nil) || (!b.spec.Atomic && b.execute == nil) {
				return nil, errors.New("relay: invalid binding mode")
			}

			if b.spec.Reversible != (b.undo != nil) {
				return nil, fmt.Errorf("relay: compensation contract missing or unexpected: %s", b.spec.Key())
			}

			if _, ok := n.bindings[b.spec.Key()]; ok {
				return nil, fmt.Errorf("relay: duplicate binding %s", b.spec.Key())
			}

			n.bindings[b.spec.Key()] = &b
		}
	}

	identities := map[string]string{}

	for _, d := range c.Definitions {
		if nilLike(d) {
			return nil, errors.New("relay: nil definition")
		}

		m := cloneManifest(d.Definition())

		if err := validateManifest(m); err != nil {
			return nil, err
		}

		hash := m.Hash
		m.Hash = ""
		raw, _ := json.Marshal(m)

		if digest(raw) != hash {
			return nil, errors.New("relay: invalid manifest hash")
		}

		m.Hash = hash
		identity := m.Name + "@" + m.Version

		if prior, ok := identities[identity]; ok && prior != hash {
			return nil, errors.New("relay: same workflow version has conflicting plans")
		}

		identities[identity] = hash

		for _, s := range m.Nodes {
			if s.Operation.Service == c.Service && !clientOnly {
				b, ok := n.bindings[s.Operation.Key()]

				if !ok {
					return nil, fmt.Errorf("relay: unbound local operation %s", s.Operation.Key())
				}

				if b.spec != s.Operation {
					return nil, fmt.Errorf("relay: contract mismatch %s", s.Operation.Key())
				}
			}
		}

		n.definitions[m.Hash] = m
	}

	return n, nil
}

func digest(b []byte) string { x := sha256.Sum256(b); return hex.EncodeToString(x[:]) }
func (n *Node) key(tenant, id string) store.Key {
	return store.Key{Namespace: n.cfg.Namespace, Service: n.cfg.Service, Tenant: tenant, Run: id}
}
func (n *Node) Service() string { return n.cfg.Service }

func (n *Node) update(
	ctx context.Context,
	key store.Key,
	init func(int64) *runState,
	fn func(*runState, store.Transaction) error,
) error {
	var due bool
	var result Snapshot
	err := n.cfg.Store.Update(ctx, key, func(tx store.Transaction) error {
		r := tx.Record()
		var s *runState
		if len(r.Data) == 0 {
			if init == nil {
				return store.ErrNotFound
			}

			s = init(tx.Now().UnixMilli())
		} else {
			var err error
			s, err = n.decodeState(*r)
			if err != nil {
				return err
			}
		}

		s.tx = tx

		if err := fn(s, tx); err != nil {
			return err
		}

		if err := n.advance(s, tx.Now().UnixMilli()); err != nil {
			return err
		}

		s.UpdatedAt = tx.Now().UnixMilli()
		// Capture the result before encoding removes duplicate projections.
		result = s.Snapshot
		result.Steps = nil
		data, err := n.encodeState(s)
		if err != nil {
			return err
		}

		r.Data = data
		r.WakeAt = s.wake()
		due = r.WakeAt <= s.UpdatedAt

		return nil
	})

	if err == errUnchanged {
		return nil
	}

	if err != nil {
		return err
	}

	if result.State.Terminal() || result.State == RequiresAttention {
		n.publishResult(key, result)
	}

	if due && n.serving.Load() {
		n.notify()
	}

	return nil
}

// Returning this from a journal callback rolls back a stale scan or a
// duplicate delivery without rewriting the record or advancing its revision.
var errUnchanged = errors.New("relay: unchanged journal")

// Hints coalesce. The journal remains authoritative, including on restart
// and when another process commits work without notifying this node.
func (n *Node) notify() {
	select {
	case n.wake <- struct{}{}:
	default:
	}
}

// Serve owns neither the DB nor the transport client; their creator closes
// them after Serve returns. Cancellation stops workers, not business runs.
func (n *Node) Serve(ctx context.Context) error {
	if n.clientOnly {
		return ErrClientOnly
	}

	if !n.serving.CompareAndSwap(false, true) {
		return errors.New("relay: node already serving")
	}

	defer n.serving.Store(false)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	transportDone := make(chan error, 1)
	go func() { transportDone <- n.cfg.Transport.Consume(ctx, n.cfg.Service, n.Receive) }()
	// Each reservation covers both the claim and its handlers. A worker
	// returns unused slots immediately and completed slots after commit.
	free := n.cfg.Concurrency
	released := make(chan int, free)
	var keys []store.Key
	var wg sync.WaitGroup
	ticker := time.NewTicker(n.cfg.PollInterval)
	defer ticker.Stop()

	n.notify()
	var result error
	consumed := false
loop:
	for ctx.Err() == nil {
		// More slots may have been returned while Due was reading the
		// journal. Use all available capacity before splitting a new batch.
		for len(released) > 0 {
			free += <-released
		}

		for len(keys) > 0 && free > 0 {
			// Split the currently available slots across runs in scan order.
			slots := max(1, free/len(keys))
			key := keys[0]
			keys = keys[1:]
			free -= slots
			wg.Add(1)
			go func() {
				defer wg.Done()

				if err := n.process(ctx, key, slots, released); err != nil && ctx.Err() == nil {
					n.cfg.Logger.ErrorContext(ctx, "relay processing failed", "service", n.cfg.Service, "run", key.Run, "error", err)
				}
			}()
		}

		var wake <-chan struct{}

		if free > 0 {
			wake = n.wake
		}

		select {
		case slots := <-released:
			free += slots
		case <-wake:
			var err error
			keys, err = n.cfg.Store.Due(ctx, n.cfg.Namespace, n.cfg.Service, n.cfg.Concurrency*4)
			if err != nil {
				keys = nil

				if ctx.Err() == nil {
					n.cfg.Logger.ErrorContext(ctx, "relay scan failed", "service", n.cfg.Service, "error", err)
				}
			} else if len(keys) == n.cfg.Concurrency*4 {
				n.notify()
			}
		case <-ctx.Done():
			break loop
		case err := <-transportDone:
			consumed = true

			if ctx.Err() == nil {
				if err == nil {
					err = errors.New("relay: transport stopped unexpectedly")
				}

				result = err
			}

			cancel()
			break loop
		case <-ticker.C:
			n.notify()
		}
	}
	cancel()
	wg.Wait()

	// Consume implementations must honor context cancellation.
	if !consumed {
		<-transportDone
	}

	return result
}

// Tick executes a bounded deterministic scheduling pass, useful for tests and
// externally scheduled workers. It is safe to call from multiple replicas.
func (n *Node) Tick(ctx context.Context) error {
	if n.clientOnly {
		return ErrClientOnly
	}

	keys, err := n.cfg.Store.Due(ctx, n.cfg.Namespace, n.cfg.Service, n.cfg.Concurrency*4)
	if err != nil {
		return err
	}

	for _, k := range keys {
		if err := n.process(ctx, k, 1, nil); err != nil {
			return err
		}
	}

	return nil
}

func detached(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
}
