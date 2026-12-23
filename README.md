# Relay

Relay runs typed Go workflows across services. Each service keeps a journal
so a worker can pick up unfinished work after a restart.

[Run Relay in your browser](https://stremovskyy.github.io/relay/) and make
the last step fail once. Compare the handler counts before and after a retry.

[Go documentation](https://pkg.go.dev/github.com/stremovskyy/relay) · [v0.1.0 test coverage](https://stremovskyy.github.io/relay/coverage-v0.1.0.html) · [Discussions](https://github.com/stremovskyy/relay/discussions)

For example, checkout records a charge and the receipt service goes offline.
When it comes back, it registers the receipt using the saved charge. If the
customer submits the same order again, the same request key reopens the
original run. A notification can finish later.

**Release [v0.1.0](CHANGELOG.md).** The core requires Go 1.23+
and uses only the standard library. The five [integration adapters](docs/ADAPTERS.md)
require Go 1.26+. Relay is licensed under the [MIT license](LICENSE).

## Quickstart

From the repository root with Go 1.23 or later, run

```sh
go run ./examples/quickstart
```

```text
Sum of squares of [5 12] = 169
```

[main.go](examples/quickstart/main.go) registers the two [math functions](examples/quickstart/math.go)
and connects them in one workflow. The snippets below form the body of
`calculate() error`. Only `main` calls `log.Fatal`, after cleanup has finished.

```go
mathService := relay.NewService("math")

square := relay.NewOperation(mathService, "square", relay.Func(squareNumber)).ReadOnly()
sum := relay.NewOperation(mathService, "sum", relay.Func(addNumbers)).ReadOnly()

sumOfSquares := relay.Pipe[[]int, int]("sum-of-squares").
    Each(square).
    Then(sum).
    MustBuild()

node, err := relay.NewNode(memory.Config("quickstart")).Service(mathService).Build()
if err != nil {
    return err
}

calculator, err := relay.Register(node, sumOfSquares)
if err != nil {
    return err
}
```

`relay.Func` adapts a plain Go function. `NewOperation` registers the handler
on `mathService` and Go infers its input and output types. `Pipe[[]int, int]`
declares the input and result of the whole calculation. `MustBuild` checks
that each step accepts the preceding result.

`.ReadOnly()` tells Relay that both functions are safe to repeat without
changing business data. Relay can then process several squares in one batch.

`Each(square)` squares 5 and 12 independently. `Then(sum)` receives both
results and adds 25 and 144. Change `numbers` to try other inputs.
The operations and workflow each default to `v1` and can be
[versioned independently](docs/API.md#contracts).

`Register` checks the plan against the node's handlers and returns a reusable
client. Start the worker, then send the numbers through that client.

```go
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()

if err := node.Start(ctx); err != nil {
    return err
}

defer node.Stop()

numbers := []int{5, 12}
run, err := calculator.ForTenant("demo").WithInput(numbers).Submit(ctx)
if err != nil {
    return err
}

result, err := run.Wait(ctx)
if err != nil {
    return err
}

fmt.Printf("Sum of squares of %v = %d\n", numbers, result)

return nil
```

Each submission here creates a new run. `Wait` returns the integer `169`.
`defer node.Stop()` waits for the worker to shut down on every return path.

The [memory adapter](adapters/memory/config.go) creates a private queue and
journal for the example. It disables message authentication. All data is
lost when the process exits. To see Relay retry just the addition, run
`go test -v quickstart_test.go` and read the [retry test](quickstart_test.go).

[Explore the examples by Relay feature](examples/README.md) to find the workflow,
worker bindings and computation in each demo.

## Distributed Quickstart

Run the same calculation from the repository root with Docker Compose.
See the [distributed example](examples/distributed/README.md) for setup.

```sh
make quickstart-distributed
```

Keep the stack running. In a second terminal, submit a calculation to
caller A. Use the returned ID to check progress and read the result on B.

```sh
curl -i http://127.0.0.1:8081/runs -H 'Idempotency-Key: example-1' \
  -H 'Content-Type: application/json' -d '[5,12]'
curl http://127.0.0.1:8082/runs/RUN_ID
```

Both [caller replicas](examples/distributed/caller/main.go) share the
workflow journal. Repeating the request with the same key and numbers
returns the same ID. Two square workers and one sum worker execute the
[operations](examples/distributed/contracts/math.go) through Redis. The
result is `169`. Press Ctrl+C to remove the demo and its data.

Run `make check-distributed` to kill A mid-run and check recovery on B.
See the [distributed example](examples/distributed/README.md) for the
HTTP responses and service setup.

## Genesis

[Genesis](examples/genesis/README.md) simulates two galaxies in 3D.
A tree worker builds a Barnes–Hut octree, gravity workers process blocks
of stars in parallel and the caller commits the next frame to MySQL.
Scale each service independently while the simulation runs.

```sh
make genesis
```

Open [the local dashboard](http://127.0.0.1:8090) and press **Run simulation**.
Use **Worker** colors to see how Redis and Relay distribute the blocks.
See the [Genesis guide](examples/genesis/README.md) for setup and controls.

## Prism

[Prism](examples/prism/README.md) renders a scene across seven Relay
services. Click a glass sphere to see how a reflection travels from
the camera down to scalar arithmetic and back to the finished pixel.

```sh
make prism
```

Open [the light laboratory](http://127.0.0.1:8092). Switch to **Workers**
to see which instances computed each colour channel. Choose **Scalar lab**
to distribute every ray or **One by one** to submit a separate call for
each scalar operation in normalization and reflection. Run `make check-prism`
to compare renders before and after losing a caller.

## Virtual CPU

[Virtual CPU](examples/virtualcpu/README.md) computes the Quickstart's
`5² + 12² = 169` across ten Relay gate services using Redis.

```sh
make virtualcpu
```

Open [the local dashboard](http://127.0.0.1:8091) and press **Run program**.
Use **−** and **+** under a gate to scale its workers and run again to
compare times. Run `make check-virtualcpu` to verify all 13 levels.

## Try a worker failure

Run `CHAOS=1 make prism` to inject random faults into the private demo.
For a specific failure, try `CHAOS=crash CHAOS_SERVICE=gravity make genesis`.
[Failure drills](docs/TESTING.md#worker-failure-drills) also work with
Distributed Quickstart and Virtual CPU. Run `make check-chaos` to verify all
four examples with one fault at a time.

## Use Relay in a service

Run the following commands in your application's Go module. If you are
using the source archive, unpack it next to your application and point Go
at that directory first. Skip this step for a published module.

```sh
go mod edit -replace github.com/stremovskyy/relay=../relay
```

Install the core module.

```sh
go get github.com/stremovskyy/relay@v0.1.0
```

Add only the adapters you use. For Redis with Asynq, install the matching
adapter. When using the archive, first add a [local replacement](docs/ADAPTERS.md)
for the adapter as well.

```sh
go get github.com/stremovskyy/relay/adapters/asynq@v0.1.0
```

Import `github.com/stremovskyy/relay`. Pass a handler that takes a `relay.Call`
and returns a result and an error directly to `NewOperation`. For a
[shared contract](docs/API.md#shared-contracts), declare the operation using
the service name. In the worker, call `operation.On(service).Bind(handler)`
or `operation.On(service).BindFunc(fn)` for a plain Go function.
Build the provider with `relay.NewNode(config).Service(service).Build()`
and process requests with `node.Serve(ctx)`. Register workflows on the caller. Configure [signing keys](docs/SECURITY.md) and a journal.
[MySQL or PostgreSQL](docs/ADAPTERS.md#sql-transport) can also deliver work
between services. [Asynq](docs/ADAPTERS.md#asynq) and [Kafka](docs/ADAPTERS.md#kafka)
are separate transport options.

Submit the calculation on the worker or a [journal-only client](docs/API.md#journal-only-clients)
connected to the same database. Derive the tenant from the authenticated
caller. For requests that might be retried, pass the same request ID to
`WithKey` each time.

```go
run, err := calculator.ForTenant(tenant).
    WithKey(requestID).
    WithInput([]int{5, 12}).
    Submit(ctx)
if err != nil {
    return 0, err
}
return run.Wait(ctx)
```

`Submit` returns a `Run[int]` once the initiating service saves the request.
Repeating the same request returns the same run. Changing the input while
reusing its ID returns `relay.ErrConflict`.
An HTTP handler can save `run.ID` and return immediately. A timeout in
`Wait` leaves the workflow running. Check progress with `run.Status(ctx)`
or [reopen the run](docs/API.md#submit-observe-and-recover) by ID.

## Limitations

- Each service commits its progress and outgoing messages in one local
  transaction. Delivery can repeat. Relay has no distributed transaction
  across services. The caller decides completion and [cancellation](docs/RECOVERY.md#cancellation).
- Use `.ReadOnly()` for steps without side effects. For a database write, use
  the [journal transaction](docs/LOCAL_SQL.md). A provider may charge a card
  even when the request times out. [Resolve the original operation](docs/EFFECTS.md)
  by key before retrying. Relay cannot guarantee exactly-once external effects.
- Plans have fixed dependencies. `Each` processes up to 32 items at a time
  with a default limit of 256 per collection. The journal retains completed
  runs until you [remove them](docs/OPERATIONS.md#retention).

## Documentation

- [Quickstart source](examples/quickstart/main.go) · [Payment workflow](docs/PAYMENT.md)
- [Timers and business deadlines](docs/API.md#timers-and-business-deadlines) · [Operation retries](docs/API.md#operation-retries)
- [API](docs/API.md) · [Adapters](docs/ADAPTERS.md) · [Architecture](docs/ARCHITECTURE.md)
- [Troubleshooting and diagnostics](docs/SUPPORT.md) · [Recovery](docs/RECOVERY.md) · [Operations](docs/OPERATIONS.md)
- [Contributing](CONTRIBUTING.md) · [Testing](docs/TESTING.md) · [Changelog](CHANGELOG.md)
