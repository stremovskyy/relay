# Recovery and compensation

Start with the [support guide](SUPPORT.md#find-the-failing-step) to identify
the run and the service holding the relevant record. Always authorize the
operator for the tenant and action.

| Situation | Where to act | Action |
|---|---|---|
| `Submit` returned no reliable response | Initiating service | Retry the same key and input |
| `Wait` timed out | Initiating service | Reopen the run with `relay.Get` |
| Customer requests cancellation | Initiating service | Call `run.Cancel(ctx)` and observe the decision |
| One step is in `attention` | Worker service owning that step | Review the cause, then call `node.Resume(ctx, tenant, runID, stepID)` |
| A provider result is uncertain | Worker service owning the effect | Reconcile the original operation through [`Resolve`](EFFECTS.md) |

## Cancellation

Call `run.Cancel(ctx)` on the initiating service. Another participant returns
`relay.ErrUnauthorized`. A nil error confirms that the request was recorded
on the initiating service, which owns the decision. For a single final
operation, claiming it locally or dispatching it remotely closes the
cancellation window. A later request returns `relay.ErrTooLate`.

If cancellation wins, the caller sends a stop to each provider with
outstanding work. A participant can still start work until it commits that
stop in its own journal. It then
skips unstarted work and reconciles outstanding operations. An intent saved
before the stop may still reach the provider. The original operation can
only use `Resolve` after stop, even if the adapter previously returned
`Retry`. Compensations have separate operation identities.

The caller waits for a terminal result for every dispatched operation
before starting compensation. A delivery acknowledgment alone is insufficient.
An unavailable worker or unresolved result can delay this point indefinitely.

## Manual policy

With `OnFailure: relay.Manual`, a run needs review if some changes succeeded
before a failure or cancellation. For example, a failed receipt after a
confirmed charge leaves the refund decision to the application. It can start
a separate refund workflow with its own key. If nothing changed, Relay can
finalize failure or cancellation once all required services have responded.

`Resume` restarts the retry budget for a local step in `attention`. It
preserves attempts, effect keys and results. A workflow-level
`REQUIRES_ATTENTION` decision can have no resumable step. In particular,
review a partial payment under the [payment policy](PAYMENT.md#failure-policy)
before taking further business action.

## Signal deadlines

The first `Await` for a missing signal records a deadline using the store clock.
When a step is waiting only for signals, Relay schedules it for the earliest
outstanding deadline. A matching `Signal` wakes it sooner. Each handler invocation
has a new attempt number, but suspending for a signal preserves the remaining
`MaxAttempts` budget. Provider retries still count toward that budget.

A callback recorded before the deadline remains valid even if workers restart
after the deadline. A missing or late callback puts the step in attention with
code `signal_deadline_expired`. Relay retains callbacks received at or after the
deadline. After checking the callback and the external outcome, an authorized
operator can call `node.Resume(ctx, tenant, runID, stepID)` on the service that
owns the waiting step. The handler can then read the late callback. Resuming
while the signal is still missing leaves its original deadline in place.

For [`AwaitUntil`](API.md#timers-and-business-deadlines), the store timestamps
receipt even if a signal arrives before the handler runs. A signal recorded
strictly before the deadline remains valid across downtime. At the deadline
the handler can turn `relay.ErrDeadlineExceeded` into a business result.
Propagating it unchanged puts the step in attention with `deadline_exceeded`.
Once the deadline is registered, a new late signal returns `relay.ErrTooLate`.
An identical replay of an already accepted signal remains idempotent.
`Resume` cannot extend the deadline or turn a late signal into an on-time one.

## Explicit compensations

Register an undo handler after the managed handler and set
`OnFailure: relay.Compensate` in the plan.

```go
allocate := relay.NewOperation[Request, Resource](storage, "allocate").
    Bind(allocateHandler).
    WithCompensation(releaseHandler)
```

For a [shared contract](API.md#shared-contracts), declare `.Reversible()` in
the contract package. In each worker, use
`contracts.Allocate.On(storage).Bind(allocateHandler).WithCompensation(releaseHandler)`.

With [code generation](API.md#optional-code-generation), declare both
methods on the same interface and name the compensator with `//relay:undo`.

```go
//relay:undo Release
Allocate(relay.Call, Request) (Resource, error)
Release(relay.Call, relay.Compensation[Request, Resource]) (relay.Unit, error)
```

For reversible SQL work, use `Local` inside a managed handler.
The generator rejects `//relay:undo` on a `relay.Transaction` method.

Once all required services have responded, Relay checks that every step
that made a confirmed change has a compensator. If any are missing, Relay
pauses for review before running the first compensation.

Compensations execute serially in reverse topological order. For `Each`, only
confirmed successful children are compensated, in reverse persisted array order.
The compensator receives original input, output, step ID and reason, and has its
own durable operation identity and recovery state.

A compensator may run again after a crash. Check ownership before deleting a
resource. For example, if another workflow has since claimed a reservation,
deleting it by ID alone would release the wrong reservation.

`COMPENSATED` means every declared compensation succeeded. Check the
compensator's contract to see exactly what changed. A rejected or unresolved
compensation requires attention.

## Post-success work

Each `AfterSuccess` action has its own retry budget and can require
attention after the main run succeeds. Retrying a notification leaves
the payment result unchanged.
