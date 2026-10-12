# Architecture

## How a request moves between services

The [payment workflow](PAYMENT.md) spans three services.

1. The banker records the request and pending handoffs in its journal.
2. A worker runs the charge handler. The confirmed charge supplies the
   input for receipt registration.
3. The receipts worker records its decision and the outgoing messages
   for the banker and notifier. Those messages can arrive independently.
4. The banker's `Wait` sees the result once its local view catches up.
   A notification can still be pending.

## Ownership

Each service keeps a local journal. A versioned manifest lists the operations
and their dependencies. The service that runs the final step decides whether
to complete, cancel or recover the run. If all its replicas are offline,
that decision waits. There is no separate coordinator to deploy.

## Acceptance and delivery

The initiating service derives a run ID from the request key and its scope.
It stores that ID, an input hash, the immutable plan and initial outgoing
commands in one local transaction. A service whose steps reference the
workflow input receives the encoded input. Keep this payload small. Each
receiver verifies the signature, namespace, sender and destination roles,
and allowed plan before recording acceptance.

The sender keeps each message in a [transactional outbox](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html)
until the receiver acknowledges it. A broker may accept a message before
the receiver sees it. If the acknowledgment gets lost, the sender retries
and the receiver acknowledges the duplicate without repeating the step.
Once the receiver commits, it can recover the work from its own journal
even if the broker loses the message.

## Execution

Workers claim due tasks using journal transactions, the store clock, leases and
monotonic fencing tokens. Heartbeats renew ownership. A stale attempt cannot
commit a journal result under an expired token. Fencing does not recall an HTTP
request already sent to a provider.

The scheduler skips a run unless its exact plan hash is registered. It
continues past full pages even when every run on the first page belongs
to another version. SQL scans use the wake time, run ID and tenant as the
cursor. Each pass of `Tick` reads one page.

`Serve` shares the node's concurrency budget across due runs. In one transaction
it can claim several independent tasks from the same run and reserve pending
outbox deliveries. Handlers start only after commit. Their results can share a
journal update, with a separate lease and token check for every attempt.
A slow sibling can keep running while other results commit. Each atomic SQL
handler still commits its own business rows and result together.

With [shared tenant limits](OPERATIONS.md#shared-tenant-limits), the claim
transaction also leases a tenant slot and admits one handler per run per pass.
Without those limits, a fresh `ReadOnly` collection can reserve up to four times
the available handler slots within the current 32-item window. Only free
slots start handlers. The claim transaction assigns a separate fencing
token to each reserved item and defers its next claim until lease expiry.
The item stays ready until its first durable action or result records
the attempt. If the worker disappears first, another worker can reclaim
it with a new token and the original retry budget.

The worker dispatches reserved siblings as fast results arrive during
the first millisecond. A slower wave returns unused reservations with
its results and can claim the next wave in the same transaction. A stall
before the first result releases reservations in a separate update after
100 ms or at the first heartbeat boundary, whichever comes first.
Cancellation can skip undispatched items.
Managed actions still acquire the journal lock and verify the token before
recording intent. Mutable and atomic operations use ordinary slot claims.

After a successful local group, the same transaction can seal the completed
window and reserve the next siblings. Handlers start after that commit.
A worker yields after at most four consecutive successful groups. Partial
completions, pending deliveries and cancellation return to the normal scan.

Local commits with immediately due work wake the scheduler. Periodic scans
cover writes from other processes, future retries and expired leases. The
journal supplies all work after restart. `Tick` performs one bounded pass
with at most one handler per due run.

After a crash, a handler starts again at its first line. Keep inputs,
result types and operation names stable across attempts. [Effect](EFFECTS.md)
records intent before I/O and returns the saved result or calls `Resolve`
with the original key. [Local](LOCAL_SQL.md) commits a SQL change with
its checkpoint. A final atomic handler can commit business rows, workflow
completion and outgoing messages in one transaction.

## Parallel dependencies

Independent steps can run concurrently. A step with several inputs waits
for all of them. `Each` validates the entire array
against `MaxFanout` before starting work. Up to 32 items execute in a window.
Larger collections store ordered input blocks and keep one window of mutable
tasks per collection in the run record. The original array index determines
each child ID, including across restarts. A duplicate result cannot complete
another child.

When all children in a window settle, the service appends their immutable
records and advances the cursor in the same transaction. A parked or retrying
child holds its window open. A definitive rejection is remembered while the
remaining windows run. Cancellation stops admission, skips unstarted items
and waits for started work to settle. The owner reads the original values
from its journal for compensation. It assembles a successful result once
in input order after the last window closes.

A window of ordinary first-attempt successes stores the parent, the starting
index and parallel arrays of inputs and outputs. A retry, effect, signal,
deadline or failure keeps the detailed task records for the whole window.
Assembly checks the index, item count and total result length as it copies
JSON into a single output array. The local paged task holds one copy of the
aggregate in the run record. Readers reconstruct local projections from it.
Queued dependency and status messages retain their own payloads.
Once a direct array dependency has been paged and all local consumers
have bound their inputs, the service can discard the binding copy.
Read-only intermediate steps report status to the final service and send
their outputs to dependent services. Compensation keeps its original values.

See [deployment versions](OPERATIONS.md#deployment-versions) before changing the page format.

Progress reports carry the active children, a count of settled items and
exceptions to first-attempt success. `Snapshot` expands this description
on request. `Inspect` also reads the archived pages for local details.
`Wait` can observe completion from the run record alone.

## Status reads

For run records of at least 16 KiB before compression the writer prepends
a status header to the stored body in the same commit. Tag 2 is followed by
a two-byte big-endian length, a four-byte big-endian CRC32 and the indexed
JSON projection. The header has its own 16 KiB bound, separate from the
body limit. The header lives inside the same column as the body.
`Status` checks the header and identity without verifying the full body.
Small records are decoded directly. `InspectPage` reads only intersecting
history windows. `ExportDiagnostics` uses aggregate progress and exceptions
in the run record.

## Completion

The final service serializes the claim of the final task with cancellation.
If cancellation wins, each worker stops new required work when it records
the stop locally. Once the final task owns the decision, a late cancellation
cannot reverse an external action. See [recovery](RECOVERY.md#cancellation).

The final service commits the result and post-success commands in one
transaction. A notification can reach its destination before the initiating
service sees the updated status.

`Run.Wait` subscribes before its first journal read. A local commit can deliver
the result to all waiters on that node. Other writers are observed through
polling. A journal-only client starts at 10 ms and doubles the interval up to
50 ms. A worker uses a 50 ms fallback. The built-in stores return only
metadata when the caller already has the current revision. Canceling a
wait unsubscribes that caller and leaves the run active.

## Storage model

Each service serializes updates on the run record. SQL uses `relay_state`
for the record and `relay_pages` for immutable pages keyed by the same
namespace, service, tenant and run, plus a one-based page number. Pages
have no scheduler entries. Their count commits with the run revision.
The file store creates new pages exclusively and syncs both the files
and their directory before atomically publishing the record. An interrupted
write can leave unpublished files beyond the committed count. They remain
invisible and the next append can reuse their numbers.

The final service reconstructs step views and local collection reports from
validated task links. It retains remote outcomes, compensation data and
queued messages. Relay serializes the aggregate as JSON. At 4 KiB or more,
it stores a single byte `0x01` followed by a zlib stream if the combined
record is smaller. The same encoding applies to collection pages.
Store implementations must treat the record and its pages as opaque bytes.
