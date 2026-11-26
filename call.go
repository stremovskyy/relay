package relay

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sync/atomic"
	"time"

	"github.com/stremovskyy/relay/internal/routing"
	"github.com/stremovskyy/relay/store"
)

type callScope struct {
	node          *Node
	key           store.Key
	task          string
	token         uint64
	ctx           context.Context
	worker        context.Context
	active        atomic.Bool
	closed        atomic.Bool
	managed       atomic.Bool
	fault         atomic.Pointer[Failure]
	atomicHandler bool
	info          AttemptInfo
}

// Call identifies one handler attempt. Its managed operations require a
// current lease and must finish before the handler returns.
type Call struct{ scope *callScope }

func (c Call) Context() context.Context {
	if c.scope == nil {
		return context.Background()
	}

	return c.scope.ctx
}

func (c Call) RunID() string {
	if c.scope == nil {
		return ""
	}

	if c.scope.info.Run != "" {
		return c.scope.info.Run
	}

	return c.scope.key.Run
}

func (c Call) Tenant() string {
	if c.scope == nil {
		return ""
	}

	return c.scope.key.Tenant
}

func (c Call) StepID() string {
	if c.scope == nil {
		return ""
	}

	return c.scope.task
}

func (c Call) Attempt() int {
	if c.scope == nil {
		return 0
	}

	return c.scope.info.Attempt
}

func (c Call) FencingToken() uint64 {
	if c.scope == nil {
		return 0
	}

	return c.scope.token
}

func (c Call) OperationKey(name string) string {
	if c.scope == nil {
		return ""
	}

	raw, _ := json.Marshal([]string{c.scope.key.Namespace, c.scope.key.Tenant, c.RunID(), c.scope.task, name})

	return "relay_" + digest(raw)
}

// Reject overlapping operations and retain failures even if the handler ignores them.
func managed[O any](c Call, fn func() (O, error)) (out O, err error) {
	if c.scope == nil {
		return out, ErrInvalidCall
	}

	if !c.scope.managed.CompareAndSwap(false, true) {
		err = Attention("concurrent_managed_operations")
		c.recordFailure(err)

		return out, err
	}

	defer c.scope.managed.Store(false)
	defer func() { c.recordFailure(err) }()

	if !c.scope.active.Load() || c.scope.closed.Load() {
		return out, ErrInvalidCall
	}

	if c.scope.atomicHandler {
		return out, errors.New("relay: managed effects cannot run inside an atomic SQL handler")
	}

	return fn()
}

func (c Call) recordFailure(err error) {
	if err == nil || c.scope == nil || !c.scope.active.Load() {
		return
	}

	next := failure(c.workerError(err), NeedsAttention)

	for {
		old := c.scope.fault.Load()

		if old != nil && failurePriority(old) >= failurePriority(next) {
			return
		}

		if c.scope.fault.CompareAndSwap(old, next) {
			return
		}
	}
}

// Only a worker shutdown interrupts a claim. A handler deadline, an explicit
// decision, a lost lease and a workflow cancellation keep their own semantics.
func (c Call) workerError(err error) error {
	if err == nil || c.scope.worker == nil || c.scope.worker.Err() == nil || c.Context().Err() == nil ||
		context.Cause(c.Context()) == errAttemptTimeout {
		return err
	}

	var f *Failure

	if errors.As(err, &f) ||
		(!errors.Is(err, c.Context().Err()) && !(c.scope.atomicHandler && errors.Is(err, sql.ErrTxDone))) {
		return err
	}

	return &Failure{Kind: Retryable, Code: "worker_stopped", interrupted: true}
}

// Close the handler's access while the worker still holds the lease to commit its result.
func (c Call) closeHandler(err error) error {
	c.scope.closed.Store(true)

	if c.scope.managed.Load() {
		c.recordFailure(Attention("managed_operation_outlived_handler"))
	}

	err = c.workerError(err)

	if f := c.scope.fault.Load(); f != nil {
		if err == nil || failurePriority(f) > failurePriority(failure(err, NeedsAttention)) {
			return f
		}
	}

	return err
}

func (t *taskState) ownsLease(token uint64, now int64) bool {
	if t == nil || token == 0 || t.Token != token || t.LeaseUntil <= now {
		return false
	}

	return t.Phase == executing || (t.Phase == ready && !t.Started && t.NextAt == t.LeaseUntil)
}

func checkTask(s *runState, c Call, now int64) (*taskState, error) {
	if c.scope == nil || !c.scope.active.Load() {
		return nil, ErrInvalidCall
	}

	t := s.Tasks[c.scope.task]

	if !t.ownsLease(c.scope.token, now) {
		return nil, ErrFenced
	}

	// A reserved item must participate in recovery as soon as a managed
	// action becomes durable, even if the handler never returns.
	if t.Phase == ready {
		t.startAttempt()
		c.scope.node.progress(s, t, now)
	}

	return t, nil
}

// Transaction gives the callback access to the journal's SQL transaction.
// Only use it inside the callback. Relay owns commit and rollback.
type Transaction struct {
	Call Call
	tx   store.Transaction
}

func (t Transaction) SQL() (*sql.Tx, error) {
	if t.tx == nil {
		return nil, store.ErrNoSQL
	}

	if t.Call.scope == nil || !t.Call.scope.active.Load() || t.Call.scope.closed.Load() {
		return nil, ErrInvalidCall
	}

	return t.tx.SQL()
}
func (t Transaction) Context() context.Context { return t.Call.Context() }
func (t Transaction) Now() time.Time {
	if t.tx == nil {
		return time.Time{}
	}

	return t.tx.Now()
}

// Local commits the result of fn with its SQL writes. On replay it returns
// the saved result for name. Use [Operation.BindAtomic] to include step completion in the commit.
func Local[O any](c Call, name string, fn func(Transaction) (O, error)) (O, error) {
	return managed(c, func() (O, error) {
		var out O

		if !routing.ValidIdentifier(name) || fn == nil {
			return out, ErrInvalidCall
		}

		var operationErr error
		err := c.scope.node.update(c.Context(), c.scope.key, nil, func(s *runState, tx store.Transaction) error {
			out, operationErr = local(c, name, fn, s, tx)

			return operationErr
		})

		// Only a store failure leaves the transaction outcome uncertain.
		if err != nil && operationErr == nil {
			return out, Retry("local_transaction_uncertain", 0)
		}

		return out, err
	})
}

func local[O any](c Call, name string, fn func(Transaction) (O, error), s *runState, tx store.Transaction) (O, error) {
	var zero O
	t, err := checkTask(s, c, tx.Now().UnixMilli())
	if err != nil {
		return zero, err
	}

	identity := "local:" + typeName[O]()

	if e := t.Effects[name]; e != nil {
		if e.InputHash != identity || e.Phase != "succeeded" {
			return zero, Attention("local_effect_state_conflict")
		}

		out, err := decode[O](e.Result)
		if err != nil {
			return zero, Attention("invalid_local_output")
		}

		return out, errUnchanged
	}

	if s.stopping(t) {
		return zero, Reject("cancelled_before_effect")
	}

	if len(t.Effects) >= 32 {
		return zero, Attention("effect_limit")
	}

	if _, err := tx.SQL(); err != nil {
		return zero, err
	}

	scoped := &callScope{
		node:          c.scope.node,
		key:           c.scope.key,
		task:          c.scope.task,
		token:         c.scope.token,
		ctx:           c.Context(),
		atomicHandler: true,
		info:          c.scope.info,
	}
	scoped.active.Store(true)
	defer scoped.active.Store(false)

	call := Call{scoped}
	out, err := fn(Transaction{Call: call, tx: tx})
	if err := call.closeHandler(err); err != nil {
		return out, err
	}

	raw, err := encode(out)
	if err != nil {
		return out, Attention("invalid_local_output")
	}

	if len(raw) > c.scope.node.valueLimit() {
		return out, Attention("value_limit")
	}

	t.Effects[name] = &effectState{
		Phase:     "succeeded",
		InputHash: identity,
		Result:    raw,
		BeganAt:   tx.Now().UnixMilli(),
		Attempts:  1,
	}

	return out, nil
}
