# Changelog

## Unreleased

### Contracts

- [Quickstart](examples/quickstart/main.go) registers plain functions with
  `relay.NewOperation` and uses `memory.Config` for a private journal and queue.
  Chain `.ReadOnly()` on `NewOperation`, `Handle` or `Op` for read-only work.
  `relay.Handle` registers functions that take a `relay.Call` and return errors.
- `NewOperation`, `Handle` and `Pipe` default to `v1`. Set an operation version with
  `relay.WithVersion` and a workflow version with `Pipe(...).Version(...)`.
- The optional [generator](docs/API.md#optional-code-generation) emits
  operations and bindings. Add `//relay:plan` for typed plan methods.
- `relay.NewService` and generated binders return `*relay.Service`. Pass the
  service directly to `NewOperation`, `Handle` and `NewNode`. Regenerate existing bindings.
  `relay.NewNode` infers the service name when given a single service.
  `node.ServeAsync` runs a worker in the background and returns a context and
  a stop function.
- Workflows expose a typed client via
  `flow.On(node).ForTenant(tenant)`. Choose `Submit` for retries, `SubmitNew`
  for independent runs or `SubmitAtomic` for transactional acceptance.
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

- Workers skip unregistered plans and honor `DrainTimeout` on shutdown.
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
- `make check-security` checks the Go patch level and scans all seven modules.
  `make check-consumer` builds a separate module against the local sources.
