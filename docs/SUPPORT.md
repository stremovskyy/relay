# Client status and troubleshooting

## What a customer should see

Have the application issue an opaque support reference when it accepts a
request. Map it privately to the tenant, initiating service and run. Check
ownership on every read. Use `run.Status(ctx)` and map its state to a short
message. Keep application-defined codes internal. Return the last known
update and the next action. Keep raw identifiers, provider responses, step
names and internal errors out of the client response.

| Relay status | Suggested message | Client action |
| --- | --- | --- |
| `ACCEPTED`, `RUNNING` | We are processing your request. | Check this request again later. |
| `RECONCILING` | We are waiting for confirmation. | Wait for confirmation. Avoid sending another request. |
| `CANCELLING`, `COMPENSATING` | Recovery is in progress. | Wait for the final status. |
| `REQUIRES_ATTENTION` | We need to review this request. | Contact support with the reference. |
| `SUCCEEDED` | Your request completed. | Open the authorized result. |
| `FAILED`, `CANCELLED`, `COMPENSATED` | Show the confirmed business outcome for this state. | Offer a new request only if business rules permit it. |

Never promise that a refund or reversal happened based on a generic state.
A failed `AfterSuccess` notification leaves the main result intact. Handle a
missing notification as a separate incident.

A timeout from `Wait` stops that caller's observation. Reopen the same run
with `relay.Get[Output](node, tenant, runID)` at the initiating service.
If acceptance itself was ambiguous, retry the original start with the same
tenant, key and input. Investigate `ErrConflict` before retrying.

## Find the failing step

1. Resolve the reference through an authorized internal tool. Compare the
   initiating service's `node.Status(ctx, tenant, runID)` with the final
   service's view. Record `State`, `Sequence` and `UpdatedAt` (Unix
   milliseconds). The final service may still be waiting for the run,
   or its latest status may be in transit.
2. Use [InspectPage](API.md#observing-large-runs) on the service owning
   the step. Check the attempt, lease, effect phase and pending outbox.
   Step IDs, codes, effect names and fencing tokens are private. Request
   only the pages you need. Each request reads the run record.
3. With the [OpenTelemetry adapter](ADAPTERS.md), find `relay.attempt` spans
   by `relay.run_id`, `relay.step` and `relay.attempt` in a restricted trace
   store. Compare `relay.attempts` and `relay.attempt.duration` (seconds)
   by service, workflow, version, compensation and result. A failed attempt
   may be retried. Keep run and tenant IDs out of metric labels.
4. Record the operator and action taken. Recheck the same run afterwards.

| Observation | Check | Safe next step |
| --- | --- | --- |
| Stale origin or growing outbox | Receiver, broker or [SQL queue](OPERATIONS.md#diagnosis), signing setup and SQL writer | Restore delivery and observe the original run. |
| Uncertain external effect | Provider lookup using the original invocation key | Reconcile through `Resolve`. Avoid issuing a new effect. |
| `signal_deadline_expired` | Callback authenticity, delivery time and provider outcome | Review a late signal before resuming the owning step. |
| `fanout_limit` or `fanout_result_limit` | Item count, result size, message and state limits | Verify capacity and correct the cause before an authorized resume. |
| Corrupt state or missing page | Reader version, run record and matching backup pages | Escalate to the storage owner. Preserve the journal. |

Only an authorized operator should call `node.Resume(ctx, tenant, runID, stepID)`
for a local attention step after resolving its cause. See
[recovery](RECOVERY.md) and [operational limits](OPERATIONS.md).

## Report a problem

Route a live customer incident privately to the owning service. Keep the
reference and links to internal traces in the restricted ticket. Record the
impact, UTC interval, owner, next update and how recovery was verified.

For a diagnostic attachment, call `raw, err := run.ExportDiagnostics(ctx)`
on the affected service. Check the error and review the JSON before sharing.
Format 1 includes the SDK version, state, cancellation flag, progress,
inbox and pending outbox counts. Local task counts include parents and items.
They separate main work, post-success work and compensation, with counts by
state, problem category and number of tasks attempted more than once.
Only known SDK codes are preserved. Other codes become `other`.
The report omits identifiers, names, times, payloads, tokens and traces.
Counts can still reveal workload size. The SDK never uploads the report.

For a reproducible SDK bug, use the [issue template](../.github/ISSUE_TEMPLATE/bug_report.md)
with synthetic data. Follow the [security policy](../SECURITY.md) for suspected
vulnerabilities. Never attach raw journal rows, signed messages, credentials,
customer data, database URLs, profiles from production or full traces.
