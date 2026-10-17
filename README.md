# Relay

Relay runs typed Go workflows across services. Each service keeps a journal
so a worker can pick up unfinished work after a restart.

For example, checkout records a charge and the receipt service goes offline.
When it comes back, it registers the receipt using the saved charge. If the
customer submits the same order again, the same request key reopens the
original run. A notification can finish later.

Relay is unreleased. The core uses only the Go standard library.
[MIT license](LICENSE).

## Quickstart

From the repository root with Go 1.23 or later, run

```sh
go run ./examples/quickstart
```

```text
Sum of squares of [5 12] = 169
```

Open [main.go](examples/quickstart/main.go) and change `numbers` to try other
inputs. `Each` squares 5 and 12 independently. `CallTask` passes both results
to `sum`, which adds 25 and 144. The same file defines the two handlers,
starts the worker and waits for the result.

The worker and its queue and journal live in one process. The example uses
`UnsafeDevelopment` for this isolated run. When the process exits, the
journal is gone. To see Relay retry just the addition, run
`go test -v quickstart_test.go` and read the [retry test](quickstart_test.go).

## Use Relay in a service

To use a local checkout in another Go module, adjust the path below and
run these commands in that module.

```sh
go mod edit -replace github.com/stremovskyy/relay=../relay
go get github.com/stremovskyy/relay
```

Import `github.com/stremovskyy/relay` and define the dependencies between steps.

```go
square := relay.Op[int, int]("math", "square", "v1", relay.ReadOnly())
sum := relay.Op[[]int, int]("math", "sum", "v1", relay.ReadOnly())

flow := relay.MustDefine("sum-of-squares", "v1", func(b *relay.Builder, numbers relay.Ref[[]int]) relay.Plan[int] {
    squares := relay.Each(b, square, numbers)
    total := relay.CallTask(b, sum, squares)
    return relay.Plan[int]{Result: total}
})
```

Bind each operation to a Go function with `relay.Bind`. Group the bindings
with `relay.Provide("math", ...)` and start a worker with `relay.New` and
`node.Serve(ctx)`. Configure [signing keys](docs/SECURITY.md) and a journal.
[MySQL or PostgreSQL](docs/ADAPTERS.md#sql-transport) can also deliver work
between services. [Asynq](docs/ADAPTERS.md#asynq) and [Kafka](docs/ADAPTERS.md#kafka)
are separate transport options.

Submit the calculation on the worker or a [journal-only client](docs/API.md#journal-only-clients)
connected to the same database. Derive the tenant from the authenticated
caller and reuse the request key across retries.

```go
key := relay.Key{Tenant: "demo", Value: "calculation-1"}
run, err := relay.Start(ctx, node, flow, key, []int{5, 12})
if err != nil {
    return 0, err
}
return run.Wait(ctx)
```

`Start` returns once the initiating service has saved the request.
An HTTP handler can save `run.ID` and return immediately. A timeout in
`Wait` leaves the workflow running. Check progress with `run.Status(ctx)`
or [reopen the run](docs/API.md#start-observe-and-recover) by ID.

## Limitations

- Each service commits its progress and outgoing messages in one local
  transaction. Delivery can repeat. Relay has no distributed transaction
  across services. The final service decides completion and [cancellation](docs/RECOVERY.md#cancellation).
- Use `ReadOnly` for steps without side effects. For a database write, use
  the [journal transaction](docs/LOCAL_SQL.md). A provider may charge a card
  even when the request times out. [Resolve the original operation](docs/EFFECTS.md)
  by key before retrying. Relay cannot guarantee exactly-once external effects.
- Plans have fixed dependencies. `Each` processes up to 32 items at a time
  with a default limit of 256 per collection. The journal retains completed
  runs until you [remove them](docs/OPERATIONS.md#retention).

## Documentation

- [Quickstart source](examples/quickstart/main.go) · [Payment workflow](docs/PAYMENT.md)
- [Timers and business deadlines](docs/API.md#timers-and-business-deadlines) · [Operation retries](docs/API.md#operation-retries)
- [API and code generation](docs/API.md) · [Adapters](docs/ADAPTERS.md) · [Architecture](docs/ARCHITECTURE.md)
- [Troubleshooting and diagnostics](docs/SUPPORT.md) · [Recovery](docs/RECOVERY.md) · [Operations](docs/OPERATIONS.md)
- [Contributing](CONTRIBUTING.md) · [Testing](docs/TESTING.md) · [Releasing](docs/RELEASING.md) · [Changelog](CHANGELOG.md)
