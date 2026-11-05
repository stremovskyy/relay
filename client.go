package relay

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/stremovskyy/relay/store"
)

// WorkflowClient submits one registered workflow. Its methods return copies
// so the same client can be shared across requests and tenants.
type WorkflowClient[I, O any] struct {
	node   *Node
	plan   *Manifest
	tenant string
	key    string
	keyed  bool
}

// Register validates a workflow on a worker or journal-only node and returns
// its typed client. Register the same plan again to get another client.
// A different plan with the same name and version is rejected.
func Register[I, O any](node *Node, flow Workflow[I, O]) (WorkflowClient[I, O], error) {
	if node == nil || node.definitions == nil {
		return WorkflowClient[I, O]{}, errors.New("relay: uninitialized node")
	}

	if flow.manifest.InputType != typeName[I]() || flow.manifest.OutputType != typeName[O]() {
		return WorkflowClient[I, O]{}, fmt.Errorf("%w: workflow type mismatch", ErrInvalidPlan)
	}

	plan, err := node.register(flow.Definition())
	if err != nil {
		return WorkflowClient[I, O]{}, err
	}

	return WorkflowClient[I, O]{node: node, plan: plan}, nil
}

// ForTenant scopes submissions to a tenant from authenticated application context.
func (c WorkflowClient[I, O]) ForTenant(tenant string) WorkflowClient[I, O] {
	c.tenant = tenant

	return c
}

// WithKey sets an idempotency key. Reuse it with the same input on retries.
// An explicit blank key is invalid.
func (c WorkflowClient[I, O]) WithKey(key string) WorkflowClient[I, O] {
	c.key = key
	c.keyed = true

	return c
}

// WithInput prepares a typed submission. The input is encoded at submission time.
func (c WorkflowClient[I, O]) WithInput(input I) Submission[I, O] {
	return Submission[I, O]{client: c, input: input}
}

// Submission holds the arguments for one workflow request.
type Submission[I, O any] struct {
	client WorkflowClient[I, O]
	input  I
}

func validateRequest(tenant, key string) error {
	if strings.TrimSpace(tenant) == "" || len(tenant) > 128 {
		return errors.New("relay: ForTenant requires a nonblank tenant of at most 128 bytes")
	}

	if strings.TrimSpace(key) == "" || len(key) > 512 {
		return errors.New("relay: request key must be nonblank and at most 512 bytes")
	}

	// JSON replaces malformed byte sequences with U+FFFD. Distinct keys
	// would then hash to the same run, or change tenant on a journal read.
	if !utf8.ValidString(tenant) || !utf8.ValidString(key) {
		return errors.New("relay: tenant and idempotency key must be valid UTF-8")
	}

	return nil
}

// Run identifies a submitted workflow and exposes its result and progress.
// A zero Run returns [ErrInvalidRun].
type Run[O any] struct {
	ID     string
	Tenant string
	node   *Node
}

// Submit records the request and returns its run without waiting for a worker.
// Without [WorkflowClient.WithKey], every call creates a distinct run.
func (s Submission[I, O]) Submit(ctx context.Context) (Run[O], error) {
	if !s.client.keyed {
		var id [16]byte

		if _, err := rand.Read(id[:]); err != nil {
			return Run[O]{}, fmt.Errorf("relay: generate request key: %w", err)
		}

		s.client.key = hex.EncodeToString(id[:])
	}

	return s.submit(ctx, nil)
}

// SubmitAtomic commits the request and the SQL writes in prepare together.
// Use [WorkflowClient.WithKey] to supply the required idempotency key.
// Duplicate requests skip prepare. Use only tx.SQL() in the callback
// and leave commit and rollback to Relay.
func (s Submission[I, O]) SubmitAtomic(ctx context.Context, prepare func(Transaction) error) (Run[O], error) {
	if prepare == nil {
		return Run[O]{}, errors.New("relay: nil submission preparation")
	}

	return s.submit(ctx, prepare)
}

func (s Submission[I, O]) submit(ctx context.Context, prepare func(Transaction) error) (Run[O], error) {
	var run Run[O]
	c := s.client
	n := c.node

	if n == nil {
		return run, errors.New("relay: unregistered workflow")
	}

	if err := validateRequest(c.tenant, c.key); err != nil {
		return run, err
	}

	m := *c.plan
	raw, err := encode(s.input)
	if err != nil {
		return run, err
	}

	if len(raw) > n.valueLimit() {
		return run, errors.New("relay: input exceeds value limit; use an immutable object reference")
	}

	identity, _ := json.Marshal([]string{n.cfg.Namespace, n.cfg.Service, c.tenant, m.Name, c.key})
	id := digest(identity)
	inputHash := digest(raw)
	err = n.update(ctx, n.key(c.tenant, id), func(now int64) *runState {
		s := newState(id, c.tenant, n.cfg.Service, m, n.cfg.Service, now)
		s.InputHash = inputHash

		if n.cfg.Propagation != nil {
			s.Trace = traceHeaders(n.cfg.Propagation.Inject(ctx))
		}

		return s
	}, func(s *runState, tx store.Transaction) error {
		if s.InputHash != inputHash || s.Manifest.Name != m.Name {
			return ErrConflict
		}

		if s.Manifest.OutputType != m.OutputType {
			return fmt.Errorf("%w: existing run uses another result schema", ErrConflict)
		}

		if len(s.Input) > 0 || s.InputPage != 0 {
			return errUnchanged
		}

		if prepare != nil {
			if _, err := tx.SQL(); err != nil {
				return err
			}

			scope := &callScope{node: n, key: n.key(c.tenant, id), ctx: ctx, atomicHandler: true}
			scope.active.Store(true)
			defer scope.active.Store(false)

			call := Call{scope}

			if err := call.closeHandler(prepare(Transaction{Call: call, tx: tx})); err != nil {
				return err
			}
		}

		// Retries retain the first accepted manifest, including across a
		// deployment of a newer workflow version with the same request key.
		s.Input = raw

		for _, service := range s.Manifest.services(false) {
			if service == n.cfg.Service {
				continue
			}

			needsInput := false

			for _, spec := range s.Manifest.Nodes {
				if spec.Operation.Service == service && usesInput(spec.Input) {
					needsInput = true
					break
				}
			}

			n.enqueue(s, service, "start", tx.Now().UnixMilli(), func(msg *message) {
				if needsInput {
					msg.Input = raw
				}
			})
		}

		return nil
	})
	if err != nil {
		return run, err
	}

	return Run[O]{ID: id, Tenant: c.tenant, node: n}, nil
}

// Get constructs a handle without I/O. Use the original result type and an authorized tenant.
func Get[O any](n *Node, tenant, id string) Run[O] { return Run[O]{ID: id, Tenant: tenant, node: n} }

// Snapshot reads the full projection, including the business result when available.
func (r Run[O]) Snapshot(ctx context.Context) (Snapshot, error) {
	if r.node == nil {
		return Snapshot{}, ErrInvalidRun
	}

	return r.node.Snapshot(ctx, r.Tenant, r.ID)
}

func (n *Node) readRun(ctx context.Context, tenant, id string) (*runState, uint64, error) {
	if tenant == "" || len(id) != 64 {
		return nil, 0, store.ErrNotFound
	}

	row, err := n.cfg.Store.Get(ctx, n.key(tenant, id))
	if err != nil {
		return nil, 0, err
	}

	s, err := n.decodeState(row)

	return s, row.Revision, err
}

// Snapshot reads the latest local projection and expands all projected collection items.
func (n *Node) Snapshot(ctx context.Context, tenant, id string) (Snapshot, error) {
	s, _, err := n.readRun(ctx, tenant, id)
	if err != nil {
		return Snapshot{}, err
	}

	return s.snapshot(), nil
}

// Subscribe before reading the journal so a local commit racing the first
// read cannot be missed. Each waiter can leave independently.
func (n *Node) subscribe(key store.Key) (<-chan Snapshot, func()) {
	ch := make(chan Snapshot, 1)

	n.waitMu.Lock()

	if n.waiters == nil {
		n.waiters = make(map[store.Key]map[chan Snapshot]struct{})
	}

	if n.waiters[key] == nil {
		n.waiters[key] = make(map[chan Snapshot]struct{})
	}

	n.waiters[key][ch] = struct{}{}
	n.waitMu.Unlock()

	return ch, func() {
		n.waitMu.Lock()
		delete(n.waiters[key], ch)

		if len(n.waiters[key]) == 0 {
			delete(n.waiters, key)
		}

		n.waitMu.Unlock()
	}
}

// Called only after Store.Update commits. Detach the group before sending
// so no subscriber can receive a second result or block the worker.
func (n *Node) publishResult(key store.Key, snap Snapshot) {
	n.waitMu.Lock()
	group := n.waiters[key]
	delete(n.waiters, key)
	n.waitMu.Unlock()

	for ch := range group {
		ch <- snap
	}
}

// Wait listens for a local commit and polls the journal for other writers.
// Canceling ctx stops this observation without canceling the workflow.
// A local worker failure interrupts a pending wait. A normal stop allows
// other replicas to finish the run.
func (r Run[O]) Wait(ctx context.Context) (O, error) {
	var zero O
	n := r.node
	if n == nil {
		return zero, ErrInvalidRun
	}

	if r.Tenant == "" || len(r.ID) != 64 {
		return zero, store.ErrNotFound
	}

	snap, err := n.wait(ctx, n.key(r.Tenant, r.ID))
	if err != nil {
		return zero, err
	}

	if snap.State == Succeeded {
		return decode[O](snap.Result)
	}

	return zero, &RunError{ID: r.ID, State: snap.State, Code: snap.Code}
}

func (n *Node) wait(ctx context.Context, key store.Key) (Snapshot, error) {
	ready, leave := n.subscribe(key)
	defer leave()

	const maxPoll = 50 * time.Millisecond
	delay := maxPoll

	if n.clientOnly {
		delay = 10 * time.Millisecond
	}

	reader, _ := n.cfg.Store.(store.ChangeReader)
	row, err := n.cfg.Store.Get(ctx, key)
	var revision uint64
	var stopped *worker

	for {
		if err != nil {
			return Snapshot{}, err
		}

		if revision == 0 || row.Revision != revision {
			s, err := n.decodeState(row)
			if err != nil {
				return Snapshot{}, err
			}

			if s.Snapshot.State.Terminal() || s.Snapshot.State == RequiresAttention {
				return s.Snapshot, nil
			}

			revision = row.Revision
		}

		// A local result committed while the worker was shutting down takes
		// precedence over a transport failure. Check it before reporting err.
		if stopped != nil && stopped.err != nil {
			return Snapshot{}, stopped.err
		}

		w := n.worker.Load()
		var workerDone <-chan struct{}

		if w != nil && w != stopped {
			workerDone = w.done
		}

		timer := time.NewTimer(delay)

		select {
		case <-workerDone:
			timer.Stop()
			stopped = w
		case <-ctx.Done():
			timer.Stop()

			return Snapshot{}, ctx.Err()
		case snap := <-ready:
			timer.Stop()

			return snap, nil
		case <-timer.C:
		}

		delay = min(2*delay, maxPoll)
		if reader != nil && revision != 0 {
			row, err = reader.GetIfChanged(ctx, key, revision)
		} else {
			row, err = n.cfg.Store.Get(ctx, key)
		}
	}
}

// Cancel records a cancellation request for the final service.
// After a nil return, check [Run.Status] for the decision.
func (r Run[O]) Cancel(ctx context.Context) error {
	if r.node == nil {
		return ErrInvalidRun
	}

	n := r.node

	return n.update(ctx, n.key(r.Tenant, r.ID), nil, func(s *runState, tx store.Transaction) error {
		if s.Origin != n.cfg.Service {
			return ErrUnauthorized
		}

		if s.Snapshot.State.Terminal() {
			return ErrTooLate
		}

		if s.Control != nil {
			if s.Control.Decision != "" {
				return ErrTooLate
			}

			n.stop(s, "cancelled", tx.Now().UnixMilli())
		} else {
			for _, out := range s.Outbox {
				if out.Message.Kind == "cancel" {
					return nil
				}
			}

			n.enqueue(s, s.Manifest.authority(), "cancel", tx.Now().UnixMilli(), nil)
		}

		return nil
	})
}

// Resume retries a local step that needs attention. It preserves operation
// keys, unresolved effects, saved results and compensation history.
// The application must authorize the operator before calling Resume.
func (n *Node) Resume(ctx context.Context, tenant, id, step string) error {
	return n.update(ctx, n.key(tenant, id), nil, func(s *runState, tx store.Transaction) error {
		t := s.Tasks[step]
		if t == nil {
			return store.ErrNotFound
		}

		if t.Phase != attention {
			return errors.New("relay: only an attention step can be resumed")
		}

		if !t.Undo && !t.After && s.Snapshot.State.Terminal() {
			return ErrTooLate
		}

		if !t.Started && !t.Undo && t.Parent == "" {
			// Input binding and fanout limits can park a plan node before
			// execution. Let advance recheck them before any handler runs.
			t.Phase = waiting
			t.NextAt = 0
		} else {
			t.Phase = retrying
			t.NextAt = tx.Now().UnixMilli()
		}
		t.RetryBase = t.Attempt

		// Release callbacks received after their deadline only on explicit
		// operator recovery. Missing callbacks keep their original deadlines.
		for name, signal := range t.Signals {
			if signal.Late {
				signal.Late = false
				t.Signals[name] = signal
			}
		}

		t.Problem = nil
		t.Revision++
		n.progress(s, t, tx.Now().UnixMilli())

		return nil
	})
}
