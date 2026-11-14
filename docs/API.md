# API

The [sum of squares example](../examples/quickstart/main.go) uses `import "github.com/stremovskyy/relay"`.

| Task | API |
|---|---|
| Describe work | [Operations and plans](#plans) or [optional code generation](#optional-code-generation) |
| Wait for a time or callback | [Timers and business deadlines](#timers-and-business-deadlines) |
| Bound attempts and retries | [`WithAttemptTimeout` and `WithRetry`](#operation-retries) |
| Find runs or retire old payloads | [`ListRuns` and `Prune`](OPERATIONS.md#retention) |
| Run a worker | `relay.NewNode` with [`node.Start` or `node.Serve`](#runtime) |
| Accept work without running a worker in the same process | [`relay.NewClient`](#journal-only-clients) |
| Submit, wait or reopen | [`relay.Register`, `Submit`, `run.Wait` and `relay.Get`](#submit-observe-and-recover) |
| Read progress or diagnose a failure | [`Status`, `InspectPage` and `ExportDiagnostics`](#observing-large-runs) |
| Stop work or retry a parked step | [`run.Cancel` and `node.Resume`](RECOVERY.md) |

## Contracts

### Local operations

Pass the handler to `NewOperation` to register it on the service and let Go
infer the operation types. Wrap a plain `func(I) O` in `relay.Func` as in
[Quickstart](../examples/quickstart/main.go).

```go
payments := relay.NewService("payments")
charge := relay.NewOperation(payments, "charge", chargeHandler)
save := relay.NewOperation[Receipt, Result](payments, "save").
    BindAtomic(saveHandler)

checkout := relay.Pipe[Request, Result]("checkout").Then(charge).Then(save).MustBuild()
```

If the operation already declares its types, bind the handler directly.
Each method registers the handler on the service and returns the operation.

| Handler | Registration |
|---|---|
| `func(I) O` | `.BindFunc(fn)` |
| `func(relay.Call, I) (O, error)` | `.Bind(fn)` for [managed effects](EFFECTS.md) or [retries](../quickstart_test.go) |
| `func(relay.Transaction, I) (O, error)` | `.BindAtomic(fn)` for [atomic SQL writes](LOCAL_SQL.md#atomic-publication) |

Use `.ReadOnly()` only for operations without side effects. Relay can batch
read-only `Each` items and skip them during compensation. The default operation
version is `v1`. Chain `.Version("v2")` to change it independently of the workflow.

### Shared contracts

Pass the service name to `NewOperation` to declare a contract in a common
package. This declaration holds no handlers or worker references. Declare
transaction and compensation requirements here so callers can build the
same plan without importing the implementation.

```go
// Package contracts
var Charge = relay.NewOperation[Request, Receipt]("payments", "charge")
var Save = relay.NewOperation[Receipt, Result]("payments", "save").Atomic()
```

Each worker creates its own service and binds a private copy with `.On`.

```go
payments := relay.NewService("payments")
contracts.Charge.On(payments).Bind(chargeHandler)
contracts.Save.On(payments).BindAtomic(saveHandler)
```

`.On` requires the name in the contract to match the local service.
`NodeBuilder.Build` rejects missing, nil or duplicate handlers and mismatched
transaction or compensation modes. Finish local registration before
building workflows or creating nodes. Both keep their own settings.

### Optional code generation

If several workers share Go interfaces, `relaygen` can derive their operations
and bindings from one file. Consider a payment service with one method.

```go
//relay:service banker
type Banker interface {
    Charge(relay.Call, Request) (Charged, error)
}
```

This generates `BankerChargeOperation` for the plan and `BindBanker` for the worker.
The default operation ID is `banker/charge@v1`. Only the first letter of the
method name is lowercased.

Add `//relay:plan Create Request Active` to generate plan methods.
For a service method with several arguments, the generator combines the
inputs into one typed object. Methods return `relay.Ref[T]`.
Use `relay.Field` to select a JSON field. For a collection of workspace
IDs, `relay.Each(p.Builder, StorageAllocateOperation, ids)` uses the same
builder as `p.Storage.Allocate`. [Submit the workflow](#submit-observe-and-recover)
through the registered client scoped to the caller’s tenant.

| Directive | Where to put it | Meaning |
|---|---|---|
| `//relay:service banker` | Above an interface | Set the service ID |
| `//relay:op register v2` | Above a method | Override the operation name and version |
| `//relay:readonly` | Above a method | Declare that the operation has no mutable business effects |
| `//relay:undo Release` | Above a managed method | Name the [compensator](RECOVERY.md#explicit-compensations) in the same interface |
| `//relay:plan Create Request Active` | Contract file | Add `CreatePlan`, `DefineCreate`, `MustCreate` and service methods |

Keep annotated interfaces in one file and import the SDK as `relay`.
With `//relay:plan`, the names `Builder` and `Input` are reserved for plan fields.
Embedded and generic service interfaces and variadic methods are unsupported.
Bindings reject nil and typed-nil implementations.

Run these commands in the directory containing your `contracts.go`.
The first writes `relay_gen.go`. The second checks it without writing files.

```sh
go run github.com/stremovskyy/relay/cmd/relaygen
go run github.com/stremovskyy/relay/cmd/relaygen -check
```

Commit the generated file with its contract. Consumers can build it with
`go build`.

## Plans

Use `relay.Pipe[Input, Output]` to describe a sequence. Go infers types from
the arguments to a function. `Pipe` takes only a name, so declare both
types here. The first step receives the workflow input.

`Then` passes the entire preceding result to one invocation. `Each` takes a
slice, processes its items independently and returns a slice in the same order.

`Pipe` defaults to `v1`. Use `.Version("v2")` before `Build` or `MustBuild` to
change the workflow version. This leaves each operation's version unchanged.

In [Quickstart](../examples/quickstart/main.go), the same operations can
define a single-step workflow or a longer calculation.

```go
oneSquare := relay.Pipe[int, int]("one-square").Then(square).MustBuild()

sumOfSquares, err := relay.Pipe[[]int, int]("sum-of-squares").
    Each(square).
    Then(sum).
    Build()
```

Each call to `Then` or `Each` appends a step to the builder. `Build` checks
the input, every connection and the final output, returning `relay.ErrInvalidPlan`
on a mismatch. The error identifies the incompatible step. `MustBuild` panics
on invalid declarations. A built workflow is independent of later additions.
The [plan limit](OPERATIONS.md#runtime-limits) applies to the number of steps.
`Each` counts as one step regardless of collection size.

For branches, `AfterSuccess` or compensation policies, use `Define` with
an explicit `Plan`. Both forms use the same plan validation and journal format.

A plan fixes the dependencies between steps. `Ref[T]` points to a future
result, so a Go `if` cannot branch on its value. Keep I/O, time and
randomness out of the builder. Use `MustDefine` for static declarations
and `Define` to return validation errors to the caller.

Every action must be reachable from either `Result` or `AfterSuccess`.
Validation rejects an action on both paths, cycles, missing or foreign
references and incompatible object fields.

Independent steps can execute concurrently. Combine inputs with `Object`,
project a field with `Field` and add a fixed value with `Const`. For a
variable-length input, `relay.Each` processes a collection under one workflow ID.

The worker opens at most 32 children at a time for each collection. Later
items wait until the current window settles. A retry, `Await` or attention
step can delay the next window. Early signals are retained by item ID.
Results follow the original collection order. `MaxFanout` limits the total
item count and defaults to 256. See the [storage model](ARCHITECTURE.md#storage-model).

## Handlers and scopes

| Signature | Meaning |
|---|---|
| `func(relay.Call, Input) (Output, error)` | Use [`Effect`](EFFECTS.md) for providers or [`Local`](LOCAL_SQL.md) for a SQL checkpoint |
| `func(relay.Transaction, Input) (Output, error)` | Atomic local SQL action |

Relay calls `Validate() error` on inputs and outputs that implement it.
The worker saves the result and schedules dependent steps.

A `Call` is created by the runtime and expires when the handler returns. Do not
retain it in a goroutine, use it concurrently for managed actions or reuse it in
another run. A zero or expired scope returns an error. A managed error stays
with the attempt even if the handler ignores it. Atomic handlers roll back on such errors.

Return `relay.Retry(code, delay)` only when repeating the operation is safe.
An ordinary unclassified handler error needs attention. An ordinary error
from a managed provider adapter leaves the effect uncertain. See
[effect classification](EFFECTS.md#result-classification).

Plan dependencies provide parallelism. One handler should represent one external
business effect or one local SQL unit. Unjournaled HTTP/SQL remains outside the
runtime's guarantees.

## Timers and business deadlines

Return the wait error from a managed handler. Relay saves the wake time in
the journal and releases the worker. Any replica of that service can claim
the step when due. The handler runs again from the beginning, so use the
same wait name on replay and journal side effects with [`Effect`](EFFECTS.md)
or [`Local`](LOCAL_SQL.md).

| Call | When the handler can continue |
|---|---|
| `relay.Sleep(call, "cooldown", time.Minute)` | One minute after the first call, measured by the store |
| `relay.SleepUntil(call, "open", opensAt)` | At or after the given instant |
| `relay.AwaitUntil[T](call, "approval", expiresAt)` | With a timely signal or `relay.ErrDeadlineExceeded` |
| `relay.Await[T](call, "approval", time.Hour)` | With a signal. Expiry [requires operator review](RECOVERY.md#signal-deadlines) |

For example, an invitation can expire as a normal outcome.

```go
func invitation(call relay.Call, expiresAt time.Time) (string, error) {
    answer, err := relay.AwaitUntil[string](call, "reply", expiresAt)
    if errors.Is(err, relay.ErrDeadlineExceeded) {
        return "expired", nil
    }
    return answer, err
}
```

Use a positive duration or a fixed timestamp from the input. Keep each name
unique within a step. A completed timer stays complete on replay. Relay rounds
wake times up to milliseconds. A worker can run later when all replicas are
busy or offline. A timer releases its slot without holding a SQL transaction
or a goroutine. Managed waits cannot run inside an atomic handler.

For a recurring read, chain `.ReadOnly()` on the operation and return
`relay.Recheck(call, 20*time.Second)` while a fresh lookup is still needed.
Each suspension reuses the step's next wake time, consumes no retry and
keeps no timer history. Any new signal to that step wakes the read early.
Repeated delivery of the same signal leaves the schedule unchanged.
Check a business deadline on each read. Use `AwaitUntil` when no
intermediate checks are needed. Keep mutations and managed effects
out of a rechecking step.

## Operation retries

A delivery that needs a long backoff can use its own policy.

```go
delivery := relay.NewService("delivery")
deliver := relay.NewOperation(delivery, "send", sendHandler).
    WithAttemptTimeout(35 * time.Second).
    WithRetry(relay.RetryPolicy{
        MaxAttempts: 700,
        MinDelay:    time.Second,
        MaxDelay:    time.Hour,
    })
```

Each invocation gets up to 35 seconds, including work done by adapters.
A zero timeout inherits `Config.AttemptTimeout`. Handlers must respect
`call.Context()`. A deadline does not establish the outcome of a request.

Here `relay.Retry("busy", 1024*time.Second)` schedules a retry in 1,024 seconds.
A zero delay selects exponential backoff with jitter. The explicit bounds apply
to either delay. Zero policy fields inherit the [worker settings](OPERATIONS.md#runtime-limits).
Set the same defaults on all replicas. Each item of `Each` has its own budget.

`MaxAttempts` includes the first attempt. A committed wait preserves the remaining
budget. `Retry`, `Unknown` and attempts lost to lease expiry count against it.
A lost response followed by a lookup that authorizes another send can use
two attempts per send. Check the business expiry before sending. An attempt
limit alone cannot guarantee a delivery window.
`call.Attempt()` still increases on every invocation. A provider can return
[`Awaiting`](EFFECTS.md#result-classification) while it is processing a request.

The policy belongs to the workflow manifest. Change the workflow version
when changing a policy. The same binding can serve old and new plans.
Outbox delivery continues to use the worker settings.

## Runtime

A worker needs a namespace, a service ID, a store, a transport, protocol
authentication and its local bindings. Only the caller registers workflows. Use
the [SQL](ADAPTERS.md#sql-transport) or [Asynq](ADAPTERS.md#asynq) setup.

`relay.NewService(name)` groups the handlers for a service.
Build the node after binding the handlers. Register each workflow you submit
once during startup.

```go
node, err := relay.NewNode(config).Service(payments).Build()
if err != nil {
    return err
}

orders, err := relay.Register(node, checkout)
if err != nil {
    return err
}
```

With a single service, `Build` infers `config.Service` when omitted. For multiple
binding groups, specify the service ID explicitly. Every group must belong to
that service. `Build` validates the configuration and bindings. It runs no DDL.

`Register` validates the workflow against the node's handlers and returns a
`WorkflowClient[Request, Result]` for this version of checkout. Registering the
same plan again is safe. A different plan with the same name and version
fails registration. Use a new version when the plan changes.

A provider that only handles incoming operations can call
`relay.NewNode(config).Service(payments).Build()` and `node.Serve(ctx)`.
It needs no workflow registration. A replica of the caller that recovers
work without submitting requests can use `.Workflow(checkout)` or
`config.Definitions` to register the plans it serves.

For a background worker in the same process, start the node before submitting
work as in [Quickstart](../examples/quickstart/main.go).

```go
if err := node.Start(ctx); err != nil {
    return err
}
defer node.Stop()
```

`Start` checks the transport if it implements `Check(context.Context) error`,
performs the first journal scan and launches the consumer and scheduler.
Broker connections and partition assignments can finish asynchronously.
Only one worker may run on a node at a time.

Use `node.Serve(ctx)` to block until the worker stops and return its error
to a supervisor. Cancel the context or call `node.Stop()` to start
[shutdown](OPERATIONS.md#worker-shutdown). `Stop` waits for the transport
and active handlers. Repeated calls return the same worker error until
the next successful start. Close clients and databases after shutdown.

A local worker failure interrupts `run.Wait(ctx)` with the worker error if
the run is still pending. An orderly shutdown leaves the run available to
other replicas. Cancel the wait context to stop observing it. If you need
to report a worker error outside a wait, check the return value of `Stop`
or use `Serve`.

With `relayasynq.NewWithServer`, the application constructs the native client
and server. The adapter starts and shuts down the server. Queue names
must match `relayasynq.Queue(namespace, service)`. For tests and external
schedulers, `Tick` performs one bounded scheduling pass.

## Submit, observe and recover

Reuse the client returned by `relay.Register` on a worker or a
[journal-only node](#journal-only-clients). Derive the tenant from authenticated
application context. Each call to `ForTenant` and `WithKey` returns a copy.
`WithInput` prepares the request. Relay encodes its input when you submit.

```go
run, err := orders.ForTenant(tenant).
    WithKey(orderID).
    WithInput(input).
    Submit(ctx)
if err != nil {
    return err
}
```

`Submit` returns a typed `Run` after the initiating journal accepts the
request. The worker can pick it up later. Save `run.ID` to return immediately,
or call `run.Wait(ctx)` for the result.

| After `orders.ForTenant(tenant)` | When to use it |
|---|---|
| `.WithKey(key).WithInput(input).Submit(ctx)` | A retry should reopen the same run. Reuse the key and input if the response is lost. |
| `.WithInput(input).Submit(ctx)` | Every call should create a new run. Relay generates a random key. Retrying can repeat the work. |
| [`.WithKey(key).WithInput(input).SubmitAtomic(ctx, prepare)`](LOCAL_SQL.md#atomic-acceptance) | A business row and a request must commit together. Retries skip `prepare` after acceptance. |

Tenant and key must be nonblank UTF-8 strings, up to 128 and 512 bytes
respectively. `WithKey("")` is an error. Use a stable business key for
payments and other effects that must survive submission retries.
`SubmitAtomic` always requires an explicit key.

The identity includes namespace, initiating service, tenant, workflow name
and key value. The workflow version is excluded. A duplicate keeps the first
accepted plan. Different encoded input or a different result schema under the
same identity returns `relay.ErrConflict`. Keep compatible readers, definitions
and workers available for [pending runs](OPERATIONS.md#deployment-versions).

- `run.Wait(ctx)` returns the typed result on main success. It does not wait
  for notifications. A known failed, cancelled, compensated or attention
  state returns a `*relay.RunError`. A context or journal error alone says
  nothing about the business outcome.
- `relay.Get[Result](node, tenant, id)` creates a handle without I/O. Use the
  original result type. The next read accesses that node’s local journal.
  An uninitialized handle returns `relay.ErrInvalidRun`. A missing record
  returns `store.ErrNotFound`. Use `errors.Is` for both.
- `run.Cancel(ctx)` submits a cancellation request on the initiating service.
  `node.Resume(ctx, tenant, runID, stepID)` retries a local step that needs
  attention. Enforce application authorization for [both actions](RECOVERY.md).

## Observing large runs

Authorize the tenant and run before any read. These are local journal reads.
Read workflow status and results on the caller. Calling `run.Wait(ctx)` on
an operation provider returns `relay.ErrUnsupported`. Inspect the provider’s
journal for local effects, leases and retries. Read every page from the
same service.

- `run.Status(ctx)` returns a `RunStatus` with state, sequence, update time,
  cancellation request, code and progress. It never expands item histories.
  `ItemsTotal` counts main-path `Each` items admitted so far and can grow.
  `ItemsCompleted` counts settled items, including rejected and skipped ones.
  Both exclude `AfterSuccess`. Check `State` for the outcome. Keep application
  failure codes internal.
- `run.InspectPage(ctx, opts)` returns status, service, local journal revision,
  inbox and pending outbox counts, total local steps and a slice of step
  details. Roots, including compensation steps, sort by ID. Each parent's
  items follow in input order. Offsets are zero-based. At or past the end
  the page is empty. The default limit is 32. Negative offsets, negative limits and
  limits over 256 return an error.
- `run.ExportDiagnostics(ctx)` returns JSON bytes. See the
  [sharing guidance](SUPPORT.md#report-a-problem).

The same calls on `node` take `tenant, runID` immediately after `ctx`.
For a consistent traversal, reuse the revision of the first page.

```go
opts := relay.InspectOptions{Limit: 32}
for {
    page, err := run.InspectPage(ctx, opts)
    if err != nil {
        return err
    }
    // Present page.Steps in the authorized operator view.
    if page.NextOffset == 0 {
        break
    }
    opts.Offset, opts.Revision = page.NextOffset, page.Revision
}
```

A zero revision accepts the latest record. If a commit changes the revision,
`relay.ErrInspectionChanged` signals that the caller should discard previous
pages and restart at offset zero. A revision belongs to one local run.
It can change even when the status sequence stays the same.

`run.Snapshot(ctx)` expands all projected steps and can include the full business
result. `node.Inspect` expands the projection and reads the full local
history without the result. Keep both views private.

## Static analysis

To check the example handlers, run

```sh
go run ./cmd/relaylint ./examples/quickstart
```

`relaylint` checks handler syntax for ignored managed errors and goroutines.
It cannot follow every call into helper functions. Run `go vet` and the
race detector as well.

## Journal-only clients

Use a journal-only client when an API accepts requests and a separate
process executes them. Connect both to the same **writer** and use matching
namespace, initiating service and workflow definitions.

```go
node, err := relay.NewClient(relay.Config{
    Namespace: namespace,
    Service:   origin,
    Store:     journal,
})
if err != nil {
    return err
}

orders, err := relay.Register(node, checkout)
if err != nil {
    return err
}
```

The client can submit work, read results and submit authorized control
requests using the local journal. It needs no handlers, broker connection
or signing key. `Start`, `Serve`, `Tick` and `Receive` return `relay.ErrClientOnly`.
A separate `relay.NewNode` worker must run to process accepted work and deliver
outgoing messages. The host application must authorize callers, enforce
tenant scope and protect SQL writer credentials.
