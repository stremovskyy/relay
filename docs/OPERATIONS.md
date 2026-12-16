# Operations

## Before starting a worker

1. Provision the [journal and transport](ADAPTERS.md) and check the
   journal on the writer with `journal.Check(ctx)` for SQL stores.
   For SQL delivery check `queue.Check(ctx)` separately.
2. Verify the namespace, service ID, [trusted keys](SECURITY.md) and
   operation contracts on each side. Register workflow definitions on the caller.
3. Exercise a complete request on disposable services. Check the main
   outcome and post-success work separately, then reopen it by key.
4. Monitor overdue tasks, pending outbox records and worker exits.
   Investigate a growing backlog before increasing concurrency.

## Runtime limits

Zero selects the default for each `relay.Config` field below. A transport
can have its own polling, lease and timeout settings.

| Setting | Default |
|---|---:|
| `Concurrency` per node | 8 |
| `TenantConcurrency` across replicas | Disabled |
| `DrainTimeout` | 0 (immediate cancellation) |
| `PollInterval` | 100 ms |
| `ResultBatchDelay` | 0 (commit immediately) |
| `Lease` | 3 s |
| `AttemptTimeout` | 20 s |
| `RetryMin` / `RetryMax` | 1 s / 1 min |
| `MaxAttempts` per step | 100 |
| `MaxFanout` | 256 |
| `MaxMessageBytes` | 4 MiB |
| `MaxStateBytes` | 32 MiB |

The runtime also enforces the following limits. They apply independently
of the number of worker slots.

| Resource | Limit |
|---|---:|
| One encoded value | min(`MaxMessageBytes` / 8, 256 KiB) |
| Combined JSON output of one `Each` | 75% of the message limit (3 MiB by default) |
| Static graph nodes | 128 |
| Named effects per step | 32 |
| Combined timer and wait names / signal names per step | 32 / 64 |

A worker schedules renewals every third of the lease (one second by
default). On built-in stores, up to 32 attempts started close together
on the same node for one tenant share a timer. The first attempt sets
the schedule, so later arrivals can renew slightly earlier. Siblings
update their run once. Independent runs share a batch even when
`ResultBatchDelay` is zero. Atomic handlers, workers with
`TenantConcurrency` enabled and stores without `store.BatchUpdater`
renew individually.

After a crash another replica can claim the task on the first scan
after expiry. A process pause or writer outage longer than the lease can
also cause a retry. Set `Lease` above the longest expected scheduler pause
and journal write latency, allowing time for renewal. A longer lease costs
more recovery time but reduces heartbeat writes. The fencing token protects
the journal. Keep external effects idempotent across attempts.

Valid concurrency is 1–1024. Lease duration must be at least 30 ms,
`MaxMessageBytes` at least 1024 and `MaxStateBytes` at least
`MaxMessageBytes`. `RetryMax` must be at least `RetryMin`. These are
the default backoff base and retry cap. [`WithRetry`](API.md#operation-retries)
overrides settings for one operation. A worker rejects an effective minimum
above the maximum. Timers, signal waits and confirmed provider waits preserve
the remaining attempt budget.

`Concurrency` limits simultaneous handler attempts per node, including
siblings within one `Each`. Handlers that share application state must be
safe for concurrent use. Set `Concurrency` to 1 to serialize handlers on one
node. `PollInterval` controls the fallback scan. Locally committed work can
start sooner. Submitting a [remote child](ARCHITECTURE.md#execution)
does not require a spare handler slot for publication. Parents waiting on
local children must leave capacity for the children or yield with `Recheck`.
Progress snapshots can reflect several child transitions at once.
A reserved `ReadOnly` child can appear ready until the worker commits a
managed action or result. The concurrency limit applies to running handlers.
The number of commits depends on handler latency, available slots, other
workers and any managed operations.

Set `ResultBatchDelay` on a worker to collect journal writes from up to
eight different runs of the same tenant. Try `250 * time.Microsecond` and
compare commit counts and end-to-end latency under the same load. The first
result starts the timer. A full batch, another tenant or a second write for
the same run closes the group early. A sparse workload can pay the delay
without saving a commit. The configured delay must be between zero and
one third of `Lease`. Time spent writing the batch is additional.

SQL journals lock runs in key order and write the accepted states in one
revision-checked `UPDATE`. Large groups split at 64 rows or 4 MiB of state
data per statement, keeping the same transaction. A larger individual state
is written alone. Pages are persisted in that transaction too.

The scheduler rechecks the deadline under the journal lock. MySQL 8 and
PostgreSQL skip busy rows with `SKIP LOCKED` and reconsider pending work on
a later scan. Result writers still wait for the lock.

All built-in stores support this option. A single worker slot, enabled
`TenantConcurrency` or a custom store without `store.BatchUpdater` keeps
individual commits. `BindAtomic` commits successful handlers with their own
business SQL. `Tick` without a running worker still executes inline.
See [result commits](ARCHITECTURE.md#result-commits) for failure semantics.

Set provider rate limits in the application. Broker retries and workflow
retries have separate budgets. The outbox entry survives even when a
broker task exhausts its retries.

The collection limit reserves room for metadata, signatures and recovery
inputs. A child that would exceed it enters attention with
`fanout_result_limit`. Use smaller collections or immutable references. To
resume a pending child, provision compatible message, broker and state limits
across services first. The full signed envelope and journal still have to fit
their respective limits.

`MaxStateBytes` bounds the serialized run record and each page individually
before compression. Reads also enforce the limit during decompression
and verify the stream checksum. Total storage grows with the number of items.
Large inputs, combined results, exceptions and outstanding messages must
still fit their respective limits. Raising `MaxFanout` leaves these limits
unchanged. `Snapshot` and `Inspect` return one step per item, so allow memory
for the requested collection size. For polling, use `Status`. `InspectPage`
and `ExportDiagnostics` still decode the run record, which may include a
large aggregate. Only inspection reads the requested history windows.
Neither method verifies the integrity of all archived pages.

Use a fresh journal with the supplied two-table schema. This build uses
record schema 2. Run matching workers and clients together. Back up, restore
and retain the run record and all its committed pages as one unit.

## Shared tenant limits

With SQL journals, set `TenantConcurrency` to 1–1024 to cap simultaneous
handler leases for each namespace, service and tenant across replicas.
Install `relay_slots` on the journal writer first. Use the
[MySQL](../store/sqlstore/schema/slots/mysql.sql),
[PostgreSQL](../store/sqlstore/schema/slots/postgres.sql) or
[SQLite](../store/sqlstore/schema/slots/sqlite.sql) script. Give workers
SELECT, INSERT and UPDATE privileges. Call `journal.CheckTenantSlots(ctx)`
before starting workers. Enable the same limit on **every**
worker after draining workers that ignore it.

Admission, renewal and release use the task transaction. Expired owners
lose their slots. A busy tenant keeps its attempt budget and the scan moves
on to later runs. With this limit enabled, workers claim one handler per
run per pass and skip speculative `Each` reservations. Budget for the extra
SQL locking and measure with your tenant mix. This limits active leases.
An external request can outlive its lease. Retain provider idempotency and
enforce any request-per-second quota separately.

## Worker shutdown

Stop accepting traffic. For a background worker, call `node.Stop()` and check
its error. For a blocking worker, cancel the `Serve` context and wait for
`Serve` to return. Close pools only after shutdown finishes. Call `Stop` from
outside worker handlers because it waits for them to return.

Set `DrainTimeout` to give claimed work time to finish
while heartbeats continue. The handler's own deadline still applies.
Workers stop scanning and refilling `Each` batches when cancellation arrives.
Allow additional time for commits, transport shutdown and handlers to return.
Go cannot interrupt a handler that ignores its context.

An interrupted handler returning the worker context error can be claimed
again without spending its last retry. Relay checks the journal under the
lease token before retrying an interrupted atomic write. A recorded external
intent with an unknown outcome still requires `Resolve`. Use `run.Cancel`
only for a business request to stop a workflow.

## Diagnosis

Compare the caller's status with the affected worker's local view.
`Snapshot` includes business result data and requires authorization. `Inspect`
reports task/effect state, attempt, lease/token, the next wake time
(`NextAt` in Unix milliseconds) and pending outbox without the business result. See the [support guide](SUPPORT.md) for client responses,
trace correlation and reporting a reproducible problem.

For a growing outbox, check the transport, queue or topic identity, signing keys,
operation bindings and the receiver's SQL writer. For a missing handler version,
restore compatible code. For an uncertain effect, inspect the provider
lookup using the original operation key. For exhausted attempts, resolve
the cause before calling `node.Resume`.

With the [SQL transport](ADAPTERS.md#sql-transport), check the shared
`relay_messages` table as well as the service journals. Rows with
`available_at IS NULL` are parked. Group counts without reading payloads.

```sql
SELECT namespace, service, COUNT(*) AS parked
FROM relay_messages
WHERE available_at IS NULL
GROUP BY namespace, service;
```

For Asynq, verify that the server consumes the [configured queue](ADAPTERS.md#queue-and-topic-names).
Redis `PING` can succeed even if no worker is listening.

## Availability and durability

During a transport outage, each service can continue work it has already
accepted. Handoffs wait until delivery resumes. Configure persistence,
replication, backups, TLS and access controls for the broker and database.

Test worker crashes, broker and database failover, network partitions,
late callbacks and duplicate requests on the deployment topology.

## Retention

Use `node.ListRuns(ctx, relay.RunQuery{Tenant: tenant, State: relay.RequiresAttention,
UpdatedBefore: cutoff})` for operator searches. An empty tenant includes
the entire local service. Authorize this view. It includes identifiers and
failure codes. The limit bounds scanned records before filtering (default 50,
maximum 256). Set `query.After = page.Next` until `page.Next.ID` is empty,
including when a page contains no matches. Each page reflects a fresh read.

`node.Prune(ctx, tenant, runID, cutoff)` permanently removes payloads,
effects and pages from one settled single-service run. Use a nonzero
cutoff in the past. Relay checks the last journal update under lock,
including writes after the main result. It refuses distributed runs,
pending `AfterSuccess` work, unresolved effects and undrained messages.
A local projection cannot prove all peers have finished.

Choose a retention window covering support, recovery and provider replay.
After pruning, `Status` and `ListRuns` retain identifiers, counts and the
final state with `Pruned` set. The failure code is cleared. Result reads
and another `Submit` with the same identity return `relay.ErrPruned`.
Keep that record to block late duplicates. Backups and external systems
have their own retention periods.

Restoring an old database backup differs from normal process restart. It may
remove accepted-message or confirmed-effect records while external effects still
exist. Reconcile external state before replaying restored work.

## Deployment versions

Persisted plans retain exact manifests and operation schema fingerprints.
A repeated key uses the first accepted workflow version. Keep namespace,
tenant, workflow name and initiating service stable across a rollout.

- Caller replicas claim only registered plans. Keep a compatible caller
  replica serving each live version. Providers require only compatible
  bindings for the operations they accept.
- Upgrade every journal writer and reader before enabling timers,
  `Recheck`, pruning or operation timeout and retry overrides. An older writer
  can drop new fields when it rewrites a record. Only the optional tenant
  limit needs an additional SQL table.
  Keep defaults consistent across replicas sharing a service journal.
- A plan change using existing operations only requires a caller deployment.
  For a new operation version, deploy compatible providers first. Retain old
  handlers for recovery, retries and pending commands.
- For a change to the [journal format](ARCHITECTURE.md#storage-model),
  verify pending-run recovery with compatible clients and workers together.
  Avoid mixed readers and writers when the old build cannot decode new records.
- Before rolling back, verify the rollback build can read records and pages
  already written. Keep the complete journal intact.
