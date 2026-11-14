# Payment workflow

In this design, a client submits a checkout to the banker. The plan
connects three handlers.

1. `Banker.Charge` returns `Charged` with the provider payment ID and items.
2. `Receipts.Register` returns `Completed` with the application payment ID,
   customer ID, receipt ID, amount in minor units and currency. The banker
   completes the payment when it records the reply.
3. `Notifier.PaymentSucceeded` sends a notification independently.

## External integration

Use an authenticated [gateway](EFFECTS.md#http-gateway-example) for each
provider. Before sending a sandbox payment, check how the provider
deduplicates requests and looks up an operation by key.

Authorize the payer and payment method before submission. Load prices and
receipt items from a trusted source. Assign a stable ID to each payment
attempt and keep the original items for retries.

## Which identifier do I use?

| Identifier | Purpose |
|---|---|
| Application payment ID | Link the workflow to the checkout record |
| Request key (e.g. an incoming `Idempotency-Key`) | Retry submission with the same input on the banker |
| Run ID (`run.ID`) | Read that workflow again |
| `Invocation.Key` | Resolve one provider operation, such as charging or registering a receipt |

## Failure policy

A receipt timeout triggers a lookup with the original key. With
`relay.Manual`, a confirmed charge followed by a rejected receipt requires
review. Relay leaves the refund decision to the application.

The banker queues the notification after recording success. If the banker must update an order before notification,
make that write the final [atomic step](LOCAL_SQL.md#atomic-publication).
Push acceptance confirms submission to the provider. Device delivery
requires separate confirmation.
