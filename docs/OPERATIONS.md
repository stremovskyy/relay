# Operations

## Before starting a worker

1. Provision the [journal and transport](ADAPTERS.md) and check the
   journal on the writer with `journal.Check(ctx)` for SQL stores.
2. Verify the namespace, service ID, [trusted keys](SECURITY.md) and
   workflow definitions on both sides of each handoff.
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
| `PollInterval` | 100 ms |
| `Lease` | 30 s |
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
start sooner. Progress snapshots can reflect several child transitions at once.
A reserved `ReadOnly` child can appear ready until the worker commits a
managed action or result. The concurrency limit applies to running handlers.
The number of commits depends on handler latency, available slots, other
workers and any managed operations.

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

## Diagnosis

Compare the final service's status with the affected worker's local view.
`Snapshot` includes business result data and requires authorization. `Inspect`
reports task/effect state, attempt, lease/token, the next wake time
(`NextAt` in Unix milliseconds) and pending outbox without the business result. See the [support guide](SUPPORT.md) for client responses,
trace correlation and reporting a reproducible problem.

For a growing outbox, check the transport, queue or topic identity, signing keys,
manifest allowlists and the receiver's SQL writer. For a missing handler version,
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

Relay keeps journal data until you remove it. A successful run may still
have pending notifications or messages in transit. Deleting an inbox entry,
effect or request key too soon can cause a duplicate charge.

Before pruning, check that every participant has finished and drained its
outbox. Retain enough information to reject late duplicates. Test replay
against the provider's key retention window.

Restoring an old database backup differs from normal process restart. It may
remove accepted-message or confirmed-effect records while external effects still
exist. Reconcile external state before replaying restored work.

## Deployment versions

Persisted plans retain exact manifests and operation schema fingerprints.
A repeated key uses the first accepted workflow version. Keep namespace,
tenant, workflow name and initiating service stable across a rollout.

- Upgrade every journal writer and reader before enabling timers,
  `AwaitUntil` or operation retry overrides. An older writer can drop new
  fields when it rewrites a record. No SQL table change is required.
  Keep defaults consistent across replicas sharing a service journal.
- For a new plan, deploy matching definitions and handlers to receivers
  before accepting new runs. Keep older definitions and handlers available
  through main work, recovery, post-success delivery and outstanding retries.
- For a change to the [journal format](ARCHITECTURE.md#storage-model),
  verify pending-run recovery with compatible clients and workers together.
  Avoid mixed readers and writers when the old build cannot decode new records.
- Before rolling back, verify the rollback build can read records and pages
  already written. Keep the complete journal intact.
