package relay

import (
	"context"
	"encoding/json"
	"time"

	"github.com/stremovskyy/relay/internal/routing"
	"github.com/stremovskyy/relay/store"
)

// Invocation identifies one external effect across attempts. Use Key for
// idempotency and lookup even when the provider supports FencingToken.
type Invocation struct {
	Key            string
	RunID          string
	StepID         string
	Tenant         string
	FencingToken   uint64
	Attempt        int
	FirstAttemptAt time.Time
}

// Adapter executes an external operation and reconciles ambiguous outcomes by invocation key.
type Adapter[I, O any] interface {
	Execute(context.Context, Invocation, I) (O, error)
	// Resolve looks up the original operation. Resubmit only with the
	// original key and only when the provider guarantees a safe retry.
	Resolve(context.Context, Invocation, I) (O, error)
}

// AdapterFuncs implements Adapter using a pair of functions.
type AdapterFuncs[I, O any] struct {
	ExecuteFunc func(context.Context, Invocation, I) (O, error)
	ResolveFunc func(context.Context, Invocation, I) (O, error)
}

func (a AdapterFuncs[I, O]) Execute(ctx context.Context, k Invocation, in I) (O, error) {
	if a.ExecuteFunc == nil {
		var z O

		return z, Attention("missing_execute_adapter")
	}

	return a.ExecuteFunc(ctx, k, in)
}

func (a AdapterFuncs[I, O]) Resolve(ctx context.Context, k Invocation, in I) (O, error) {
	if a.ResolveFunc == nil {
		var z O

		return z, Attention("missing_resolver")
	}

	return a.ResolveFunc(ctx, k, in)
}

// EffectClient binds a stable effect name and execution window to a provider adapter.
type EffectClient[I, O any] struct {
	Name    string
	Adapter Adapter[I, O]
	// MaximumExecuteAge bounds safe re-execution after explicit Retry errors.
	// Resolve is still permitted beyond it. Zero disables this extra bound;
	// the adapter still owns the provider's idempotency-window contract.
	MaximumExecuteAge time.Duration
}

// Do runs or reconciles the named effect inside the current call.
func (e EffectClient[I, O]) Do(c Call, input I) (O, error) {
	return doEffect(c, e.Name, e.Adapter, input, e.MaximumExecuteAge)
}

// Effect journals intent before execution and reuses a confirmed result on replay.
// The adapter must reconcile unknown outcomes using the same invocation key.
func Effect[I, O any](c Call, name string, adapter Adapter[I, O], input I) (O, error) {
	return doEffect(c, name, adapter, input, 0)
}

func doEffect[I, O any](c Call, name string, adapter Adapter[I, O], input I, window time.Duration) (O, error) {
	return managed(c, func() (O, error) { return performEffect(c, name, adapter, input, window) })
}

func performEffect[I, O any](c Call, name string, adapter Adapter[I, O], input I, window time.Duration) (O, error) {
	var zero O

	if !routing.ValidIdentifier(name) || nilLike(adapter) || window < 0 {
		return zero, ErrInvalidCall
	}

	raw, err := encode(input)
	if err != nil {
		return zero, Reject("invalid_effect_input")
	}

	if len(raw) > c.scope.node.valueLimit() {
		return zero, Attention("value_limit")
	}

	inputHash := digest(raw)
	var cached *effectState
	var execute, poll bool
	var inv Invocation
	err = c.scope.node.update(c.Context(), c.scope.key, nil, func(s *runState, tx store.Transaction) error {
		t, err := checkTask(s, c, tx.Now().UnixMilli())
		if err != nil {
			return err
		}

		e := t.Effects[name]
		if e == nil {
			// Stop may have won after the handler was claimed. Serialize the
			// first intent with that decision in this same journal transaction.
			if s.stopping(t) {
				return Reject("cancelled_before_effect")
			}

			if len(t.Effects) >= 32 {
				return Attention("effect_limit")
			}

			e = &effectState{Phase: "new", InputHash: inputHash, BeganAt: tx.Now().UnixMilli()}
			t.Effects[name] = e
		}

		if e.InputHash != inputHash {
			return Attention("effect_input_changed")
		}

		if e.Phase == "succeeded" || e.Phase == "rejected" {
			cached = e

			return errUnchanged
		}

		// A Retry can mean idempotent replay is safe, even when an earlier
		// request took effect. During recovery only reconcile that intent.
		execute = e.Phase == "new" && !s.stopping(t)
		if execute {
			if window > 0 && tx.Now().UnixMilli()-e.BeganAt > window.Milliseconds() {
				return Attention("idempotency_window_expired")
			}

			e.Attempts++
		} else if e.Phase == "uncertain" && e.Problem != nil && e.Problem.Kind == Pending {
			poll = true
		} else {
			e.Resolves++
		}
		inv = Invocation{
			Key:            c.OperationKey(name),
			RunID:          s.ID,
			StepID:         t.ID,
			Tenant:         s.Tenant,
			FencingToken:   t.Token,
			Attempt:        e.Attempts,
			FirstAttemptAt: time.UnixMilli(e.BeganAt),
		}

		// Pending already has a durable intent and can only reenter Resolve.
		// Count completed polls with the outcome, saving a journal rewrite.
		if poll {
			return errUnchanged
		}

		// A crash after this commit requires reconciliation, even if the
		// process died before sending the request.
		e.Phase = "uncertain"
		e.Problem = &Failure{Kind: Uncertain, Code: "external_outcome_unknown"}

		return nil
	})
	if err != nil {
		return zero, err
	}

	if cached != nil {
		if cached.Phase == "succeeded" {
			return decode[O](cached.Result)
		}

		if cached.Problem == nil {
			return zero, Reject("effect_rejected")
		}

		return zero, cached.Problem
	}

	var out O
	var callErr error
	if execute {
		out, callErr = adapter.Execute(c.Context(), inv, input)
	} else {
		out, callErr = adapter.Resolve(c.Context(), inv, input)
	}
	var encoded json.RawMessage

	if callErr == nil {
		encoded, callErr = encode(out)
		if callErr != nil {
			callErr = Attention("invalid_external_output")
		}

		if len(encoded) > c.scope.node.valueLimit() {
			callErr = Attention("value_limit")
		}
	}

	problem := failure(callErr, Uncertain)
	persistCtx, cancel := detached(c.Context())
	defer cancel()

	err = c.scope.node.update(persistCtx, c.scope.key, nil, func(s *runState, tx store.Transaction) error {
		t, err := checkTask(s, c, tx.Now().UnixMilli())
		if err != nil {
			return err
		}

		e := t.Effects[name]

		if e == nil || e.InputHash != inputHash {
			return ErrConflict
		}

		if poll {
			e.Resolves++
		}

		if problem == nil {
			e.Phase = "succeeded"
			e.Result = encoded
			e.Problem = nil

			return nil
		}

		e.Problem = problem

		switch problem.Kind {
		case Rejected:
			e.Phase = "rejected"
		case Retryable:
			e.Phase = "new"
		default:
			e.Phase = "uncertain"
		}

		return nil
	})
	if err != nil {
		return zero, err
	}

	if problem != nil {
		return zero, problem
	}

	return out, nil
}

func pendingEffect(t *taskState) *Failure {
	var selected *Failure

	for _, e := range t.Effects {
		if e.Phase == "succeeded" {
			continue
		}

		f := e.Problem
		if f == nil {
			f = &Failure{Kind: Uncertain, Code: "effect_not_confirmed"}
		}

		if selected == nil || failurePriority(f) > failurePriority(selected) ||
			(failurePriority(f) == failurePriority(selected) && f.Code < selected.Code) {
			selected = f
		}
	}

	return selected
}

// Only confirmed processing may wait without spending the retry budget.
// An ambiguous result or a retry on another effect still needs a bounded retry.
func awaitingProvider(t *taskState) bool {
	pending := false

	for _, e := range t.Effects {
		if e.Phase == "succeeded" {
			continue
		}

		if e.Phase != "uncertain" || e.Problem == nil || e.Problem.Kind != Pending {
			return false
		}

		pending = true
	}

	return pending
}

func hasSuccessfulEffect(t *taskState) bool {
	for _, e := range t.Effects {
		if e.Phase == "succeeded" {
			return true
		}
	}

	return false
}

func hasUncertainEffect(t *taskState) bool {
	for _, e := range t.Effects {
		if e.Phase == "uncertain" {
			return true
		}
	}

	return false
}
