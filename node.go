package relay

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/stremovskyy/relay/store"
)

// Observer receives attempt metadata without business payloads.
// Implementations must handle concurrent calls, return promptly and avoid panics.
type Observer interface {
	Attempt(context.Context, AttemptInfo) (context.Context, func(error))
}

// AttemptInfo describes one invocation for an Observer.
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

// Node hosts one service or a journal-only client. Construct it with [NewNode] or [NewClient].
type Node struct {
	cfg         Config
	bindings    map[string]*Binding
	registryMu  sync.RWMutex
	definitions map[string]*Manifest
	versions    map[string]string
	serving     atomic.Bool
	wake        chan struct{}
	scanMu      sync.Mutex
	after       store.DueCursor
	offset      int
	clientOnly  bool

	waitMu  sync.Mutex
	waiters map[store.Key]map[chan Snapshot]struct{}
}

// NodeBuilder collects local services and the workflows this node accepts.
type NodeBuilder struct {
	config   Config
	services []*Service
}

// NewNode starts configuring a worker. Call [NodeBuilder.Build] to validate it.
func NewNode(config Config) *NodeBuilder {
	config.Definitions = slices.Clone(config.Definitions)

	return &NodeBuilder{config: config}
}

// Service adds local handlers. A single service also supplies the node's name.
func (b *NodeBuilder) Service(service *Service) *NodeBuilder {
	b.services = append(b.services, service)

	return b
}

// Workflow adds one allowed workflow to a worker. Use [Register] instead
// when the node also needs a typed client for this workflow.
func (b *NodeBuilder) Workflow(flow Definition) *NodeBuilder {
	b.config.Definitions = append(b.config.Definitions, flow)

	return b
}

// Build validates configuration, local bindings and allowed workflows.
// Call [Node.Serve] to start processing. The application owns the connections.
func (b *NodeBuilder) Build() (*Node, error) {
	for _, service := range b.services {
		if service == nil {
			return nil, errors.New("relay: nil service")
		}
	}

	config := b.config

	if config.Service == "" && len(b.services) == 1 {
		config.Service = b.services[0].Name
	}

	return newNode(config, false, b.services...)
}

// NewClient creates a journal-only client for submitting, observing and
// controlling runs. The application authorizes callers. A separate worker
// must serve the same namespace and service on the same writer database.
// Serve, Tick and Receive return [ErrClientOnly] on this node.
func NewClient(c Config) (*Node, error) {
	return newNode(c, true)
}

func newNode(c Config, clientOnly bool, services ...*Service) (*Node, error) {
	if err := c.prepare(clientOnly); err != nil {
		return nil, err
	}

	n := &Node{
		cfg:         c,
		clientOnly:  clientOnly,
		wake:        make(chan struct{}, 1),
		bindings:    map[string]*Binding{},
		definitions: map[string]*Manifest{},
		versions:    map[string]string{},
	}

	for _, svc := range services {
		if err := n.bindService(svc); err != nil {
			return nil, err
		}
	}

	for _, d := range c.Definitions {
		if nilLike(d) {
			return nil, errors.New("relay: nil definition")
		}

		if _, err := n.register(cloneManifest(d.Definition())); err != nil {
			return nil, err
		}
	}

	return n, nil
}

func (n *Node) bindService(svc *Service) error {
	if svc.invalid != "" {
		return fmt.Errorf("relay: %s: %s", svc.Name, svc.invalid)
	}

	if svc.Name != n.cfg.Service {
		return fmt.Errorf("relay: cannot bind service %s on %s", svc.Name, n.cfg.Service)
	}

	for _, registered := range svc.Bindings {
		if registered == nil || registered.spec == nil || registered.spec.Service != n.cfg.Service {
			return errors.New("relay: binding service mismatch")
		}

		b := *registered

		if b.spec.Atomic != (b.atomic != nil) || (!b.spec.Atomic && b.execute == nil) {
			return errors.New("relay: invalid binding mode")
		}

		if b.spec.Reversible != (b.undo != nil) {
			return fmt.Errorf("relay: compensation contract missing or unexpected: %s", b.spec.Key())
		}

		if _, ok := n.bindings[b.spec.Key()]; ok {
			return fmt.Errorf("relay: duplicate binding %s", b.spec.Key())
		}

		// Later changes to the declaration must not affect a running worker.
		spec := *b.spec
		b.spec = &spec
		n.bindings[spec.Key()] = &b
	}

	return nil
}

// register publishes an immutable plan only after all local contracts match.
func (n *Node) register(m Manifest) (*Manifest, error) {
	if err := validateManifest(m); err != nil {
		return nil, err
	}

	hash, err := m.checksum()
	if err != nil {
		return nil, err
	}

	if hash != m.Hash {
		return nil, errors.New("relay: invalid manifest hash")
	}

	for _, s := range m.Nodes {
		if n.clientOnly || s.Operation.Service != n.cfg.Service {
			continue
		}

		key := s.Operation.Key()
		b, ok := n.bindings[key]

		if !ok {
			return nil, fmt.Errorf("relay: unbound local operation %s", key)
		}

		if !n.cfg.retryPolicy(s.Operation.Retry).valid() {
			return nil, fmt.Errorf("relay: retry policy conflicts with worker limits for %s", key)
		}

		if !b.spec.matches(s.Operation) {
			return nil, fmt.Errorf("relay: contract mismatch %s", key)
		}
	}

	n.registryMu.Lock()
	defer n.registryMu.Unlock()

	identity := m.Name + "@" + m.Version

	if prior, ok := n.versions[identity]; ok {
		if prior != hash {
			return nil, errors.New("relay: same workflow version has conflicting plans")
		}

		return n.definitions[prior], nil
	}

	n.versions[identity] = hash
	n.definitions[hash] = &m

	return &m, nil
}

func (n *Node) definition(hash string) *Manifest {
	n.registryMu.RLock()
	defer n.registryMu.RUnlock()

	return n.definitions[hash]
}

func digest(b []byte) string { x := sha256.Sum256(b); return hex.EncodeToString(x[:]) }
func (n *Node) key(tenant, id string) store.Key {
	return store.Key{Namespace: n.cfg.Namespace, Service: n.cfg.Service, Tenant: tenant, Run: id}
}

// Service returns the configured local service name.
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

// A full page may consist entirely of incompatible plans or busy tenants.
// Advance even when no claims were made. End the sweep on a short page
// and wait for notification or the next poll before starting over.
func (n *Node) scan(ctx context.Context) ([]store.Key, error) {
	n.scanMu.Lock()
	defer n.scanMu.Unlock()

	cfg := &n.cfg
	limit := cfg.Concurrency * 4
	var keys []store.Key
	var err error
	if pager, ok := cfg.Store.(store.DuePager); ok {
		keys, n.after, err = pager.DuePage(ctx, cfg.Namespace, cfg.Service, n.after, limit)
	} else {
		keys, err = cfg.Store.Due(ctx, cfg.Namespace, cfg.Service, n.offset+limit)
		keys = keys[min(len(keys), n.offset):]
		n.offset += len(keys)
	}

	if err != nil || len(keys) < limit {
		n.after = store.DueCursor{}
		n.offset = 0
	}

	return keys, err
}

// ServeAsync runs [Node.Serve] in the background. Use the returned context
// for work that should stop if the worker exits. Call stop to cancel the
// worker, wait for shutdown and collect its error. Repeated calls to stop are safe.
func (n *Node) ServeAsync(parent context.Context) (ctx context.Context, stop func() error) {
	ctx, cancel := context.WithCancelCause(parent)
	done := make(chan struct{})
	var err error

	go func() {
		defer close(done)

		err = n.Serve(ctx)
		cancel(err)
	}()

	return ctx, func() error {
		cancel(nil)
		<-done

		return err
	}
}

// Serve processes work until cancellation or a worker error. Pending runs
// survive shutdown. Close the database and transport client after Serve returns.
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

		for len(keys) > 0 && free > 0 && ctx.Err() == nil {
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
			keys, err = n.scan(ctx)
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

	keys, err := n.scan(ctx)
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
