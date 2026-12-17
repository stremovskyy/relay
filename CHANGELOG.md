# Changelog

## v0.1.0-rc.3

**Compatibility.** Start with empty journals and queues. Earlier records and
messages are incompatible with journal schema 3, wire protocol 2 and Asynq
task type `relay.envelope.v2`. Deploy matching versions of callers and providers.

The [Quickstart](README.md#quickstart) runs on Go 1.23+ without external
services. The [adapter modules](docs/ADAPTERS.md) require Go 1.26+.

### Distributed execution

- Remote read-only `Each` windows can use up to four independent provider
  records. Workers batch fast results, retain per-item leases and let
  the caller assemble results in input order. Caller journals omit redundant
  copies of completed results.
- Only the caller registers the workflow. It resolves inputs, schedules
  operations, assembles ordered `Each` results and handles cancellation and
  compensation. A provider binds its operations once and can serve new
  workflows without redeployment.

### Examples

- `make quickstart-distributed` starts [two HTTP callers](examples/distributed/README.md),
  two square workers and a sum worker. Submit a calculation with an idempotency key and read
  its result by run ID from either caller. `make check-distributed` tests
  recovery after a caller crashes. Each service has its own MySQL schema
  and user. Redis carries operation requests and replies.
- `make genesis` runs the [Barnes–Hut simulation](examples/genesis/README.md).
  Scale the caller, tree and gravity services independently. `make check-genesis`
  tests recovery after Redis loses a tree and checks trajectories after scaling.
- `make prism` renders a [ray-traced scene](examples/prism/README.md). Choose
  how much work to distribute, from image tiles down to scalar operations.
- `make virtualcpu` runs the [Virtual CPU](examples/virtualcpu/README.md).
  Scale individual logic gates and compare runs across 13 levels.
- `make check-chaos` exercises [worker failures](docs/TESTING.md#worker-failure-drills)
  in all four distributed examples.

### Contracts

- [Quickstart](examples/quickstart/main.go) passes `relay.Func(fn)` directly
  to `NewOperation` so Go can infer both types. For typed operations, use
  `.BindFunc(fn)`, `.Bind(handler)` or `.BindAtomic(handler)`. All three register
  the handler and return the operation. Local `.BindAtomic` selects SQL transaction mode.
- Declare [shared contracts](docs/API.md#shared-contracts) with a service
  name. Each worker uses `.On(service)` to bind its own copy.
- Operations and workflows default to `v1`. Each has a `.Version` method.
- The optional [generator](docs/API.md#optional-code-generation) emits
  operations and bindings. Add `//relay:plan` for typed plan methods.
- `relay.NewService` and generated binders return `*relay.Service`. Regenerate
  existing bindings. Build a worker with
  `relay.NewNode(config).Service(service).Build()`. One service
  supplies the node name by default. `memory.Config` now takes only a namespace.
- `node.Start(ctx)` launches a background worker. Use `defer node.Stop()`
  to wait for shutdown. `run.Wait` reports a local worker failure while the
  run is pending. `node.Serve(ctx)` remains the blocking entry point.
- `relay.Register(node, flow)` registers a workflow and returns a typed client.
  Start the worker before sending requests in [Quickstart](examples/quickstart/main.go).
  `client.ForTenant(tenant).WithInput(input).Submit(ctx)` creates a new run.
  Add `WithKey(key)` before `WithInput` to retry safely. `SubmitAtomic` requires
  a key. Workers that only process incoming work can use `NodeBuilder.Workflow`.
- Generated methods now use `relay.Ref[T]`. Call `relay.Each` and `relay.Field`
  directly for collections and field access.

### Workflows

- [`relay.Pipe[Input, Output]`](docs/API.md#plans) chains `Each` and `Then`
  starting with a single operation. `Build` validates the connections.
  The equivalent explicit plan produces the same manifest.
- [`Sleep`, `SleepUntil` and `AwaitUntil`](docs/API.md#timers-and-business-deadlines)
  persist wake times in the shared journal. `Inspect` exposes `NextAt`.
- [`WithRetry`](docs/API.md#operation-retries) sets a retry policy per operation.
  A provider reporting `Awaiting` preserves the remaining attempt budget
  and can request a polling interval longer than the retry cap.
- `Each` processes 32 items at a time under one workflow ID. Workers
  keep completed windows on immutable journal pages and assemble results
  in input order. Large collections can exceed the [configured limits](docs/OPERATIONS.md#runtime-limits).
- Independent handlers can share a journal commit. The worker checks each
  attempt's lease and fencing token separately.
- `Wait` wakes on local commits. Polls for the same revision skip the payload
  on built-in stores.
- Workers check operation schemas for changes to underlying types.
  After recording a stop, a worker reconciles existing provider operations
  and refuses new ones.

### Storage and delivery

- [SQL delivery](docs/ADAPTERS.md#sql-transport) supports MySQL and PostgreSQL.
  Create `relay_messages` on the shared writer.
- The [journal](docs/ADAPTERS.md#sql) uses `relay_state` and `relay_pages`.
  Custom stores must commit page appends with the run record. Deploy
  [compatible readers and writers](docs/OPERATIONS.md#deployment-versions) together.
- Asynq accepts an application-owned client and server. Queue and topic
  names include the namespace length. Kafka commits accepted records up to
  the first failed delivery.

### Operations

- Caller replicas skip unregistered plans. Workers honor `DrainTimeout` on shutdown.
  `TenantConcurrency` optionally shares handler slots across replicas
  with an [additional journal table](docs/OPERATIONS.md#shared-tenant-limits).
- SQL consumers expose `Check` and `Health` and retry transient failures.
- `WithAttemptTimeout` bounds an operation. `Recheck` schedules recurring
  reads without retaining timers. New signals wake confirmed provider polls.
- [`ListRuns` and `Prune`](docs/OPERATIONS.md#retention) support operator
  searches and retirement of settled single-service payloads.
- `Run.Status` reads progress without expanding collection history.
  `InspectPage` checks the journal revision between pages.
  [Diagnostic exports](docs/SUPPORT.md#report-a-problem) omit identifiers and payloads.
- An uninitialized run returns `relay.ErrInvalidRun`, including from `Cancel`.
- Workers reject mismatched signing and verification keys at startup.
- `make check-security` checks the Go patch level and scans all modules.
  `make check-consumer` builds a separate module against the local sources.
