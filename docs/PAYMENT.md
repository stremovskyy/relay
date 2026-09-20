# Payment workflow

Run `make demo-payment` from the repository root to follow this case
with [local test gateways](../examples/payment/README.md#try-it-locally).

The [client](../examples/payment/main.go) submits a checkout to the banker.
The [plan](../examples/payment/contracts/plan.go) connects three
[handlers](../examples/payment/services/services.go).

1. `Banker.Charge` returns `Charged` with the provider payment ID and items.
2. `Receipts.Register` returns [`Completed`](../examples/payment/contracts/contracts.go)
   with the application payment ID, customer ID, receipt ID, amount in
   minor units and currency. The payment is now complete.
3. `Notifier.PaymentSucceeded` sends a notification independently.

## External integration

Each [worker](../examples/payment/worker/bind.go) uses an authenticated
[gateway](../examples/payment/gateway/HTTP.md). Check how the provider
deduplicates requests and looks up an operation by key before sending a
sandbox payment.

Authorize the payer and payment method before submission. Load prices and
receipt items from a trusted source. Assign a stable ID to each payment
attempt and keep the original items for retries.

## Which identifier do I use?

| Identifier | Purpose |
|---|---|
| Application payment ID | Link the workflow to the checkout record |
| Request key (`-key` or `Idempotency-Key` on the incoming API) | Retry submission with the same input on the banker |
| Run ID (`id` in the CLI snapshot, `operation_id` in the HTTP response) | Read that workflow again |
| `Invocation.Key` | Resolve one provider operation, such as charging or registering a receipt |

## Failure policy

A receipt timeout triggers a lookup with the original key. With
`relay.Manual`, a confirmed charge followed by a rejected receipt requires
review. Relay leaves the refund decision to the application.

The notifier can receive its command before the banker learns that the
payment succeeded. If the banker must update an order before notification,
make that write the final [atomic step](LOCAL_SQL.md#atomic-publication).
Push acceptance confirms submission to the provider. Device delivery
requires separate confirmation.
