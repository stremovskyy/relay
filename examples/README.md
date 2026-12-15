# Relay examples

Run the [Quickstart](quickstart/main.go) from the repository root with Go 1.23 or later.

```sh
go run ./examples/quickstart
```

It prints `Sum of squares of [5 12] = 169`. Start at `relay.Pipe` to see
what runs in parallel and what waits for the result. The two functions in
[math.go](quickstart/math.go) take ordinary Go values.

| What to try | Relay code | Computation |
|---|---|---|
| [Quickstart](../README.md#quickstart) · Register and run a workflow in memory | [Service, Pipe, Submit and Wait](quickstart/main.go) | [Square and add](quickstart/math.go) |
| [Distributed](distributed/README.md) · Submit on one caller and read on another | [Plan](distributed/caller/main.go), [idempotency and status](distributed/caller/workflow.go), [worker binding](distributed/square/main.go) | [Square](distributed/square/math.go) and [sum](distributed/sum/math.go) |
| [Genesis](genesis/README.md) · Commit a simulation step with its workflow result | [BuildTree → Each → commit](genesis/caller/main.go), [atomic writes and recovery](genesis/caller/workflow.go) | [Octree and forces](genesis/model/tree.go), [integration](genesis/model/model.go) |
| [Prism](prism/README.md) · Start a child workflow from a handler | [Camera](prism/camera/main.go), [child identity and retries](prism/nested/child.go), [vector fan-out](prism/vector/main.go) | [Ray tracing](prism/optics/trace.go), [vector arithmetic](prism/algebra/packet.go) |
| [Virtual CPU](virtualcpu/README.md) · Replay a program with a stable key for each batch | [Gate binding, Each and SubmitAtomic](virtualcpu/workflow.go) | [Gates](virtualcpu/machine/gates.go), [circuit](virtualcpu/machine/circuit.go) |

## Follow one request

1. Open [the two operation contracts](distributed/contracts/math.go). They
   describe the input and output of each service.
2. Compare the [local plan](quickstart/main.go) with the
   [distributed plan](distributed/caller/main.go). Both square each number
   and pass the ordered results to one addition.
3. Open [the square worker](distributed/square/main.go). It binds one
   operation and serves requests without knowing what the caller does next.
4. Use [the HTTP example](distributed/README.md) to repeat a request with
   the same key. Follow [the caller](distributed/caller/workflow.go) from
   `Submit` to `Status` and `Wait`.

The four distributed demos use Docker Compose. For connection setup see
[MySQL and Redis](infra/worker/worker.go) or
[PostgreSQL and Redis](virtualcpu/node.go). The [failure drills](../docs/TESTING.md#worker-failure-drills)
exercise the same handlers with a worker fault injected at the boundary.
