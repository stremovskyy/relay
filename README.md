# Relay

Relay runs typed Go workflows across services. Each service keeps a journal
so a worker can pick up unfinished work after a restart.

For example, checkout records a charge and the receipt service goes offline.
When it comes back, it registers the receipt using the saved charge. If the
customer submits the same order again, the same request key reopens the
original run. A notification can finish later.

Relay is unreleased. To use it in another module, [point Go at a local checkout](examples/README.md#use-a-separate-go-module).
The core uses only the Go standard library. [MIT license](LICENSE).

## Try it with Go

From the repository root, run this [single-file test](quickstart_test.go)
with Go 1.23 or later.

```sh
go test -v quickstart_test.go
```

```text
square [3 4] -> [9 16]
sum failed, retrying only sum
sum [9 16] -> 25
```

The test computes 3² + 4². It deliberately fails the first addition.
Relay retries the sum using the saved squares. The test checks that each
number was squared once. Its journal and queue live in memory.

## Run an example

With Go 1.26+, Make, Bash and Docker Compose v2+ on your machine, run

```sh
make quickstart
```

The [Quickstart](examples/quickstart/README.md) runs the calculation across
two workers. The first squares each number independently. The second gets
the squares in input order and adds them.

```text
square [3 4] -> [9 16]
sum [9 16] -> 25
```

The separate [restart example](examples/restart/README.md) then saves a step
in MySQL and exits. A new process reopens the run by ID, finishes the second
step and prints `RELAY / resumed`.

The command starts MySQL and Redis on temporary loopback ports and removes
the containers and volumes on exit. It leaves `examples/.env` untouched.
For repeated runs, see [setup](examples/README.md#setup).
For optional code generation from shared interfaces, see
[Workspace](examples/workspace/README.md#generate-bindings).

## Use Relay in a service

Import `github.com/stremovskyy/relay`. In the [single-file test](quickstart_test.go),
`Each` schedules one square per input. `CallTask` waits for all the results
before scheduling the sum.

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
run, err := relay.Start(ctx, node, flow, key, []int{3, 4})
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

- [Examples](examples/README.md) include a duplicate webhook, a batch retry
  and a [payment](docs/PAYMENT.md) with a lost charge response.
- [Timers and business deadlines](docs/API.md#timers-and-business-deadlines) · [Operation retries](docs/API.md#operation-retries)
- [API and code generation](docs/API.md) · [Adapters](docs/ADAPTERS.md) · [Architecture](docs/ARCHITECTURE.md)
- [Troubleshooting and diagnostics](docs/SUPPORT.md) · [Recovery](docs/RECOVERY.md) · [Operations](docs/OPERATIONS.md)
- [Contributing](CONTRIBUTING.md) · [Testing](docs/TESTING.md) · [Releasing](docs/RELEASING.md) · [Changelog](CHANGELOG.md)
