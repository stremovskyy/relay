# Payment gateway contract

Each [payment worker](../worker/bind.go) calls one configured gateway.
The gateway translates the contract below into a provider operation and
must support lookup by the original operation key.

| Worker | POST body | Confirmed response to POST or GET |
|---|---|---|
| Banker | `Request` | `Charged` with `provider_payment_id` |
| Receipts | `Charged` | `Completed` with `receipt_id` |
| Notifier | `Completed` | `Submission` with `provider_message_id` |

Use the exact [JSON fields](../contracts/contracts.go). The [handlers](../services/services.go)
check the returned payment ID, customer ID, amount and currency against
the original data. The charge must also preserve the item list in order.

## Execute

`POST <base>/operations` sends the typed input as JSON. Both methods send
`Authorization: Bearer <token>` and `Idempotency-Key: <Invocation.Key>`.
The invocation key identifies a single effect. The checkout request key
identifies the entire workflow. Bind the invocation key to the authenticated
account and request. Reusing it with different input must never create a
second operation.

## Resolve

`GET <base>/operations/<Invocation.Key>` looks up the original operation
without creating one. The worker uses this method after an ambiguous response,
including a timeout. A lookup miss can occur after the provider committed.
The [adapter](http.go) continues to look up the same key after a 404.

## Response handling

| Response | Relay action |
|---|---|
| 200 or 201, one valid JSON object matching the expected result | Checkpoint success |
| 202 | Look up the pending operation again |
| 422 with `{"state":"rejected"}` | Record a final refusal |
| 401, 403 or 409 | Pause for operator review of authorization or identity |
| Decoded output fails validation or confirmation checks | Pause for review before storing success |
| 404, other statuses, ambiguous 422, invalid JSON, unexpected fields or transport errors | Keep the outcome uncertain and reconcile by GET |

Both pending and uncertain results request a one-second delay and consume
the retry budget. Investigate exhausted retries before [resuming](../../../docs/RECOVERY.md).
Keep operation keys and lookup results for the full recovery horizon.

## Configuration

Use an absolute HTTPS base URL without embedded credentials, query or
fragment. HTTP is accepted only for `localhost`, `127.0.0.1` and `::1`.
The worker sets a 12-second client timeout. Redirects are refused.
The adapter limits requests and responses to 1 MiB. Relay also enforces
its [value limit](../../../docs/OPERATIONS.md#runtime-limits). An oversized
request needs attention before sending. An unreadable or oversized response
leaves the external outcome uncertain.

Use synthetic data with [make demo-payment](../README.md#try-it-locally).
Only tests supply loopback gateways. Review the provider's actual lookup
consistency, idempotency and retention before connecting a service.
