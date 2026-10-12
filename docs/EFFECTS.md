# External effects

## Adapter contract

`EffectClient[I, O]` binds a stable operation name to an adapter implementing
`Execute(context.Context, Invocation, I) (O, error)` and
`Resolve(context.Context, Invocation, I) (O, error)`.

Before sending a request, Relay records its intent, input identity and
`Invocation.Key`. A crash just before the request leaves the same record
as a crash just after the provider accepts it. On the next attempt, Relay
returns a saved result if available. Otherwise it calls `Resolve` for the
uncertain operation.

Use `Invocation.Key` as the provider's [idempotency key](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/).
Check how the provider scopes that key, how long it retains results and
when an accepted operation becomes visible to lookup.

## Result classification

| Result | Meaning |
|---|---|
| `nil` error with valid output | Confirmed success |
| `Reject(code)` | Confirmed business refusal |
| `Retry(code, delay)` | Another Execute is safe under the adapter contract |
| `Unknown(code, delay)` | The external outcome is not yet known |
| `Awaiting(code, delay)` | The provider reports unfinished processing |
| `Attention(code)` | Automatic recovery is not justified |

A provider can complete a charge even if the caller gets a timeout,
a broken connection or HTTP 500. A lookup may miss a recent charge.
Return `Unknown` while the outcome is uncertain.

Only an explicit `Retry` permits another `Execute` during ordinary processing.
`Unknown` and `Awaiting` lead to `Resolve` on reentry. An uncertain effect
parked for attention also needs reconciliation when resumed.

Use `Awaiting` only for a confirmed pending state. A positive delay sets the
polling interval, even above the retry cap. Zero selects exponential backoff.
A new, authenticated signal addressed to a polling step can bring its
next `Resolve` forward. The adapter still checks the original invocation key.
Signal data cannot confirm an effect. Deduplicated signals and ambiguous
outcomes keep their scheduled delay. If a provider mandates a minimum
interval, enforce it in the adapter before making a lookup.

A pending poll preserves the remaining retry budget. An ambiguous
`Unknown` consumes an attempt.
A provider that always reports pending can keep a step open indefinitely.
Use the business deadline and `Invocation.FirstAttemptAt` to decide when
to escalate to `Attention`. A deadline alone cannot prove refusal.

`EffectClient.MaximumExecuteAge` limits repeat execution from the first
recorded intent. After that window, another `Execute` needs attention.
Resolution remains possible. Zero disables this additional bound, including
when using the `Effect` function directly. Match the configured window to
provider retention. A compensation has its own identity.

## Handler discipline

Use `EffectClient.Do` or `Effect` for managed effects. For SQL use
[`Local` or an atomic handler](LOCAL_SQL.md). A managed error remains attached to the attempt if ignored.
A handler cannot clear an unresolved effect by returning `nil`. Best-effort work
belongs in an explicitly independent `AfterSuccess` action.

Do not put direct, unjournaled external calls between checkpoints. Keep captured
inputs stable. A managed scope is synchronous and expires on handler return.
Express parallel work in the plan.

## HTTP gateway example

The [payment gateway](../examples/payment/gateway/HTTP.md) sends a POST to
create an operation and a GET to look it up. A 404 keeps the operation
uncertain. Your gateway must translate the provider's responses into that
contract.

## Signals

`Node.Signal(ctx, tenant, run, step, name, eventKey, value)` persists a callback.
The application authenticates the provider and resolves authorized identifiers.
`Await[T](call, name, timeout)` records a deadline and releases the worker
slot until the signal arrives or the deadline expires.

A signal arriving after participant acceptance but before its handler is retained.
For events arriving before acceptance, use a durable ingress inbox.
Within a step, each signal name holds one event. Delivering the same key
and JSON value again is safe. A different key or value returns `relay.ErrConflict`.
Expiry of `Await` [requires attention](RECOVERY.md#signal-deadlines).
Use [`AwaitUntil`](API.md#timers-and-business-deadlines) to handle a missing
signal as a business result. The handler interprets a signal separately from
any saved effect result.
