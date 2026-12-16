# Architecture

## How a request moves between services

The [payment workflow](PAYMENT.md) spans three services.

1. The banker registers the checkout workflow and records the request.
2. After the charge succeeds, the banker resolves the receipt arguments
   and sends a command to the receipts service.
3. The receipts worker records its result and a reply to the banker in one
   local transaction. It has no knowledge of the notification step.
4. The banker accepts the result, completes the main workflow and queues
   the notification. `Wait` can return before notification delivery.

## Ownership

Only the initiating service (the caller) stores the workflow manifest.
It decides when dependencies are ready, sends operation requests and owns
the final decision. Its replicas share a journal. If all of them go offline,
providers can finish accepted calls and retry replies until a caller returns.

An operation provider binds the operations it offers. It keeps a local journal
of accepted commands, attempts, effects and outgoing replies. The same binding
can serve multiple callers and workflows without importing any of their plans.
A service can also initiate its own workflows and run local steps directly.

## Acceptance and delivery

The caller derives a run ID from the request key and its scope. It stores
that ID, the input hash, the immutable plan and initial ready work in one
transaction. A remote command carries a step ID, the versioned operation
contract, execution settings and resolved arguments. It contains no graph,
workflow name or downstream routing instructions.

The provider verifies the signature, routing and binding before accepting
work. Replies go only to the caller. The caller checks the provider, step
and command ID before applying progress. Revisions protect against late
reports. For a single read-only call, the first accepted progress report
or result from a running worker also acknowledges the command. The caller
removes it from the outbox in the transaction that applies the report.
If a report is delayed or lost, a duplicate delivery receives an explicit
acknowledgment. The provider keeps retrying the report independently.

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

The caller scheduler skips a run unless its exact plan hash is registered. It
continues past full pages even when every run on the first page belongs
to another version. SQL scans use the wake time, run ID and tenant as the
cursor. Each pass of `Tick` reads one page.

After a local commit the scheduler can claim a due run by key. A bounded
queue combines duplicate hints for the same key. If another commit arrives
during the claim, the scheduler checks that run again. A full queue requests
a scan. If all slots are still busy at the next poll, the scan replaces
queued hints that peers may have claimed in the meantime. Periodic scans
also find deadlines, work from other replicas and missed hints.
Every claim rechecks the journal under the same transaction rules.

`Serve` shares the node's concurrency budget across due runs. In one transaction
it can claim several independent tasks from the same run and reserve pending
outbox deliveries. Handlers start only after commit. Their results can share a
journal update, with a separate lease and token check for every attempt.
A slow sibling can keep running while other results commit. Each atomic SQL
handler still commits its own business rows and result together.

With [shared tenant limits](OPERATIONS.md#shared-tenant-limits), the claim
transaction also leases a tenant slot and admits one handler per run per pass.
Without those limits, a fresh local `ReadOnly` collection can reserve up to four times
the available handler slots within the current 32-item window. Only free
slots start handlers. The claim transaction assigns a separate fencing
token to each reserved item and defers its next claim until lease expiry.
The item stays ready until its first durable action or result records
the attempt. If the worker disappears first, another worker can reclaim
it with a new token and the original retry budget.

After the first result arrives, the worker dispatches reserved siblings
for up to two milliseconds, bounded by the next heartbeat. A slower wave returns unused reservations with
its results and can claim the next wave in the same transaction. A stall
before the first result releases reservations in a separate update after
100 ms or at the first heartbeat boundary, whichever comes first.
Cancellation can skip undispatched items.
Managed actions still acquire the journal lock and verify the token before
recording intent. Mutable and atomic operations use ordinary slot claims.

After a successful local group the same transaction can seal the completed
window and reserve the next siblings. For remote read-only calls the
provider makes a single placement decision on first acceptance. A window
of at least eight items that exceeds twice the configured slot count can
span two to four independently scheduled records. The first record
retains the original run key. The others use internal keys scoped to the
same namespace, provider and tenant. The caller, handler and diagnostics
keep the public run ID and original item indices.

A replica can reserve fast siblings only within its record. Its first
reservation is limited to the available slots or one eighth of the
window, whichever is larger. A worker yields after four consecutive
successful groups. A whole window that fits in two waves on a larger
worker can stay in one record. Atomic handlers, mutable operations and
shared tenant admission keep a single transaction boundary for claims.
A worker can resume a partition even if its concurrency has changed.

Local commits with immediately due work wake the scheduler. Periodic scans
cover writes from other processes, future retries and expired leases. The
journal supplies all work after restart. `Tick` performs one bounded pass
with at most one handler per due record.

After a crash, a handler starts again at its first line. Keep inputs,
result types and operation names stable across attempts. [Effect](EFFECTS.md)
records intent before I/O and returns the saved result or calls `Resolve`
with the original key. [Local](LOCAL_SQL.md) commits a SQL change with
its checkpoint. A remote atomic handler commits business rows and the reply
together. A final atomic handler on the caller can commit business rows,
workflow completion and outgoing messages in one transaction.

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
and waits for started work to settle. The provider reads the original values
from its journal for compensation. For a remote `Each`, the caller sends
one window of arguments at a time. The provider reports changed items
together. For read-only operations it can combine unsent progress for
the same command for up to 25 ms. A partition has its own deadline of
25 ms per child (at most 200 ms). New progress never extends that deadline.
Completion, cancellation and errors are due immediately. With message
limits below 256 KiB, collections keep
per-transaction reports to leave room for metadata. After a delivery
attempt the message is immutable, including on retries after a lost ACK.
The caller seals completed windows and assembles results in input order.

An intermediate paged collection can supply its results directly from
history to ordinary local steps. When all consumers take the whole array
and neither side requires compensation, the root records that the output
lives in pages. A worker assembles the input for each attempt. An atomic
handler reads the pages inside its fenced transaction. Final workflow
results, remote calls, nested expressions and compensation retain the
ordinary bindings.

Each partition checks the original command hash and retains its own
inbox, item leases, pages and outbox. Delivery retries can fill in a
missing partition after a crash. A running provider can acknowledge a
read-only window through its reports. The caller keeps the command until
all items have reported or the provider explicitly acknowledges complete
admission. Duplicate deliveries still receive an explicit acknowledgment.
A stop covers every partition, including records still being created.

A running worker may claim outgoing messages in the transaction that
accepts a submission, receives a delivery or commits results. Submission
reserves capacity in a separate publish queue before the transaction.
The queue and its in-flight publishes together are bounded by `Concurrency`.
Publication starts after commit. If the queue is full or publication fails,
the scheduler retries the durable outbox.

When all handler slots are occupied and a local caller is waiting, one
periodic scan at a time can resend due messages for awaited runs. This
pass cannot start another handler. A parent can therefore wait for a
remote child even on a single-slot node. A child that needs a local
handler still needs a free slot. Use a bounded wait and `Recheck` to
release the parent slot, and avoid cycles between waiting services.

A window of ordinary first-attempt successes stores the parent, the starting
index and parallel arrays of inputs and outputs. A retry, effect, signal,
deadline or failure keeps the detailed task records for the whole window.
Assembly checks the index, item count and total result length as it copies
JSON into a single output array. The caller stores collection and final
results once per task and reconstructs projections on read. After success
it can discard duplicate per-item outputs and handler inputs for irreversible
steps. Reversible operations keep the values needed for compensation.
Queued commands and replies retain their own payloads until acknowledgement.
Once a direct array dependency has been paged and its consumers have
bound their inputs, the caller can discard the binding copy.

See [deployment versions](OPERATIONS.md#deployment-versions) before changing the page format.

The caller tracks active children, a count of settled items and
exceptions to first-attempt success. `Snapshot` expands this description
on request. `Inspect` also reads the archived pages for local details.
`Wait` can observe completion from the run record alone.

### Lease renewal

A heartbeat groups active attempts by run and checks each fencing token
and expiry against the journal clock under lock. A stale attempt loses its
context while valid siblings renew together. If all attempts in a run
are stale, its revision stays unchanged. A failed write cancels the
affected calls. An uncertain batch commit cancels the whole group.
Heartbeats continue until result persistence finishes, including the time
a completed handler spends waiting for its siblings.

### Result commits

Within one run, the scheduler already groups completed siblings. With
[`ResultBatchDelay`](OPERATIONS.md) enabled, a worker can also share a
commit across independent runs. Handler results, incoming reports and
acknowledgments join before the journal update. Each run checks its own
revision, lease and inbox as applicable. Submissions, claims and business
SQL use their original transactions.

SQL stores lock the existing rows in key order and use one database
transaction. A rejected callback discards only its own staged changes.
A database write failure rolls back the transaction. The memory store
holds one lock. The file store renames individual files and shares the
final directory sync. A crash can leave a subset of those files visible.
There is no atomic dependency between different runs.

The node waits for the store to return before notifying waiters, sending
reports or acknowledging delivery. A batch failure releases no success
notifications. A retry checks the durable state again, including when the
commit succeeded but the reply was lost. No background buffer survives
the worker or owns a result after its handler slot is released.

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

The caller serializes cancellation with claiming the final local operation
or dispatching the final remote operation. A final `Each` can still be
cancelled while its items are in flight. A stop that arrives before the
command is recorded by the provider, so a late command cannot start new
work. See [recovery](RECOVERY.md#cancellation).

The caller commits the result and eligible post-success commands in one
transaction. The caller must stay available to deliver pending commands.

`Run.Wait` subscribes before its first journal read. A local commit can deliver
the result to all waiters on that node. Other writers are observed through
polling. A journal-only client starts at 10 ms and doubles the interval up to
50 ms. A worker uses a 50 ms fallback. The built-in stores return only
metadata when the caller already has the current revision. Canceling a
wait unsubscribes that caller and leaves the run active.

## Storage model

The caller serializes workflow decisions on its run record. Each provider
serializes updates within a record. Independent partitions can commit in
parallel on a row-locking database. SQLite and the file and memory stores
still serialize writes. SQL uses `relay_state`
for the record and `relay_pages` for immutable pages keyed by the same
namespace, service, tenant and run, plus a one-based page number. Pages
have no scheduler entries. Provider partition keys start with `~`.
`ListRuns` excludes those internal records. Provider inspection combines
the revisions of the participating records and reads only the history
pages needed for the requested range. It does not take a cross-record
lock. The caller remains authoritative for the workflow result. Their count commits with the run revision.
The file store creates new pages exclusively and syncs both the files
and their directory before atomically publishing the record. An interrupted
write can leave unpublished files beyond the committed count. They remain
invisible and the next append can reuse their numbers.

The caller reconstructs step views and local collection reports from
validated task links. It retains remote outcomes, compensation data and
queued messages. Relay serializes the aggregate as JSON. At 4 KiB or more,
it stores a single byte `0x01` followed by a zlib stream if the combined
record is smaller. The same encoding applies to collection pages.
Store implementations must treat the record and its pages as opaque bytes.
