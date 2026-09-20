# Charge, receipt and notification

In the [payment plan](contracts/plan.go), the banker confirms the charge
and the receipt service registers it. The notifier can be offline when
the payment completes.

## Try it locally

Run the three workers from the [repository root](../README.md).

```sh
make demo-payment
```

A local gateway accepts a charge and drops the response. The
[banker](services/services.go) looks up the charge by its original key.
The test verifies that payment succeeds before starting the notifier.
It uses MySQL, Redis and local HTTP servers. No provider credentials are needed.

## Use an authorized provider sandbox

Complete [persistent setup](../README.md#setup) first. Set the matching
[HTTP gateway](gateway/HTTP.md) URL and token in each worker’s shell.
Keep sandbox credentials out of Git.

| Worker | URL | Token |
|---|---|---|
| banker | `ACQUIRER_URL` | `ACQUIRER_TOKEN` |
| receipts | `FISCAL_URL` | `FISCAL_TOKEN` |
| notifier | `PUSH_URL` | `PUSH_TOKEN` |

Start each worker in a separate terminal.

```sh
go -C examples run ./payment -service banker
go -C examples run ./payment -service receipts
go -C examples run ./payment -service notifier
```

The [client](main.go) submits a fixed sample order for 259.00 UAH.
In a fourth terminal, set `PAYMENT_METHOD_REF` to a valid sandbox reference.
The following command can submit an actual order to the configured sandbox.

```sh
go -C examples run ./payment -client -key checkout-1 -payment-id payment-1 -method "$PAYMENT_METHOD_REF"
```

The client prints the latest snapshot. `ACCEPTED` means the request is saved.
Set `RUN_ID` to the returned JSON field `id` and read the same run again.

```sh
go -C examples run ./payment -client -run "$RUN_ID"
```

Reuse the payment key and original input after an ambiguous response.
A receipt failure after a confirmed charge requires a business decision.
See [payment recovery](../../docs/PAYMENT.md).
