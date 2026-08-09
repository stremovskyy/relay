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
	active        atomic.Bool
	closed        atomic.Bool
	managed       atomic.Bool
	fault         atomic.Pointer[Failure]
	atomicHandler bool
	info          AttemptInfo
}

// Call is a runtime-created, non-ambient capability. A zero value, a scope used
// after its handler returns, or a fenced attempt cannot mutate the journal.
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

	raw, _ := json.Marshal([]string{c.scope.key.Namespace, c.scope.key.Tenant, c.scope.key.Run, c.scope.task, name})

	return "relay_" + digest(raw)
}

func (c Call) valid() error {
	if c.scope == nil || !c.scope.active.Load() || c.scope.closed.Load() {
		return ErrInvalidCall
	}

	if c.scope.atomicHandler {
		return errors.New("relay: managed effects cannot run inside an atomic SQL handler")
	}

	return nil
}

// Managed operations are required work, not best-effort calls. Keep their
// errors on the attempt so an accidentally ignored error cannot become success.
// This guard also rejects concurrent use: parallel work belongs in the plan.
func managed[O any](c Call, fn func() (O, error)) (out O, err error) {
	defer func() { c.recordFailure(err) }()

	if err = c.valid(); err != nil {
		return out, err
	}

	if !c.scope.managed.CompareAndSwap(false, true) {
		return out, Attention("concurrent_managed_operations")
	}

	defer c.scope.managed.Store(false)

	return fn()
}

func (c Call) recordFailure(err error) {
	if err == nil || c.scope == nil || !c.scope.active.Load() {
		return
	}

	next := failure(err, NeedsAttention)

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

// closeHandler ends the user capability before committing the runtime result.
// checkTask still permits runtime bookkeeping under the acquired fencing token.
func (c Call) closeHandler(err error) error {
	c.scope.closed.Store(true)

	if c.scope.managed.Load() {
		c.recordFailure(Attention("managed_operation_outlived_handler"))
	}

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

// Transaction exposes the SAME database transaction used to persist the
// handler's result and outgoing work. Never retain it after the callback.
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

// Local journals a local unit of work atomically with its business SQL. Its
// result is replayed after a crash. A later handler completion is a separate
// recoverable commit; BindAtomic is available when publication must share it.
func Local[O any](c Call, name string, fn func(Transaction) (O, error)) (O, error) {
	return managed(c, func() (O, error) { return local(c, name, fn) })
}

func local[O any](c Call, name string, fn func(Transaction) (O, error)) (O, error) {
	var out O

	if err := c.valid(); err != nil {
		return out, err
	}

	if !routing.ValidIdentifier(name) || fn == nil {
		return out, ErrInvalidCall
	}

	var callbackErr error
	err := c.scope.node.update(c.Context(), c.scope.key, nil, func(s *runState, tx store.Transaction) error {
		t, err := checkTask(s, c, tx.Now().UnixMilli())
		if err != nil {
			return err
		}

		if e := t.Effects[name]; e != nil {
			if e.InputHash != "local:"+typeName[O]() || e.Phase != "succeeded" {
				return Attention("local_effect_state_conflict")
			}

			out, err = decode[O](e.Result)

			return err
		}

		if s.stopping(t) {
			callbackErr = Reject("cancelled_before_effect")

			return callbackErr
		}

		if len(t.Effects) >= 32 {
			return Attention("effect_limit")
		}

		_, err = tx.SQL()
		if err != nil {
			callbackErr = err

			return err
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

		out, err = fn(Transaction{Call: Call{scoped}, tx: tx})
		err = (Call{scoped}).closeHandler(err)
		if err != nil {
			callbackErr = err

			return err
		}

		raw, err := encode(out)
		if err != nil {
			callbackErr = Attention("invalid_local_output")

			return callbackErr
		}

		if len(raw) > c.scope.node.valueLimit() {
			callbackErr = Attention("value_limit")

			return callbackErr
		}

		t.Effects[name] = &effectState{
			Phase:     "succeeded",
			InputHash: "local:" + typeName[O](),
			Result:    raw,
			BeganAt:   tx.Now().UnixMilli(),
			Attempts:  1,
		}

		return nil
	})

	if callbackErr != nil {
		return out, callbackErr
	}

	if errors.Is(err, ErrFenced) || errors.Is(err, ErrInvalidCall) {
		return out, err
	}

	if err != nil {
		return out, Retry("local_transaction_uncertain", 0)
	}

	return out, nil
}
