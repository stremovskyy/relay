# Sum of squares from two HTTP servers

Send a calculation to one replica and read its result from the other.
Both serve the same workflow. Two workers square the numbers and a third
adds the results.

## Start the services

From the repository root, with Docker Compose and Make installed, run

```sh
make quickstart-distributed
```

For [random worker failures](../../docs/TESTING.md#worker-failure-drills), run
`CHAOS=1 CHAOS_SERVICE=sum make quickstart-distributed` with Python 3.9+.
Submit several different keys and compare the results on both callers.

Leave this terminal open to see the worker logs. The first run builds the
Go binaries. The launcher handles credentials and also works without local Go.
Only the two HTTP ports are published, both on loopback. If they are busy,
run `CALLER_A_PORT=9081 CALLER_B_PORT=9082 make quickstart-distributed`.

## Submit on A and read on B

In a second terminal, submit 5² + 12² to caller A.

```sh
curl -i http://127.0.0.1:8081/runs \
  -H 'Idempotency-Key: example-1' \
  -H 'Content-Type: application/json' \
  -d '[5,12]'
```

The response is `202 Accepted`. The body contains the run ID and the
`Location` header gives the path to read on either replica. Copy the
`id` value into the following commands.

```sh
id='paste-the-id-here'
curl "http://127.0.0.1:8082/runs/$id"
curl "http://127.0.0.1:8081/runs/$id"
```

While the run is `RUNNING`, repeat the GET. Both servers eventually return
the same result. The ID below is abbreviated.

```json
{"id":"05fe65f3…","state":"SUCCEEDED","items_completed":2,"items_total":2,"result":169}
```

Repeat the POST on port 8082 with the same key and numbers. The ID stays
the same, even if the calculation is still running. Change the numbers
with that key and the server returns `409 Conflict`. Use a new key for a
new calculation. A missing or blank key or invalid input returns `400`.
An unknown run ID returns `404`.

The [HTTP handlers](caller/http.go) accept a JSON array of 1 to 256 integers
within an 8 KiB body. The sum of squares must fit in a Go `int`. This local
example uses one tenant (`demo`) without HTTP authentication. In an application,
derive the tenant from the authenticated request and authorize reads and writes.

Press Ctrl+C in the first terminal to remove the containers, journals and
temporary keys. A new demo starts empty.

## See what happens when A crashes

Run the same check as CI with Docker Compose, Make and Python 3.9+.

```sh
make check-distributed
```

The [test](../../scripts/check-callers.py) starts a separate project on
temporary ports. It stops `sum`, submits a run through A and waits until B
sees both squares committed. It kills A with `SIGKILL` and starts `sum`.
B must finish the original run before the test sends another POST. The test
then checks replay, conflict handling, the result on the restarted A and
the number of calls in the worker logs. It removes the test project on exit.

## How the work is shared

Only [caller/main.go](caller/main.go) defines the workflow.
[workflow.go](caller/workflow.go) submits a request by key and reads its
status by ID. The [square](square/math.go) and [sum](sum/math.go) functions
know only the numbers. Their workers handle logging and fault injection.

```go
sumOfSquares := relay.Pipe[[]int, int]("sum-of-squares").
    Each(contracts.Square).
    Then(contracts.Sum).
    MustBuild()
```

| Service | Instances | MySQL schema | Asynq queue |
|---|---:|---|---|
| Caller A and B | 2 | `caller` | `relay.4.math.caller` |
| [Square](square/main.go) | 2 | `square` | `relay.4.math.square` |
| [Sum](sum/main.go) | 1 | `sum` | `relay.4.math.sum` |

Both callers register the same plan and run a scheduler for the process
lifetime. HTTP requests only submit or read a run. Either replica can
collect the squared numbers in input order and send them to `sum`.
If both callers stop, the providers retry delivery until a caller returns.
The providers share [operation contracts](contracts/math.go) and have no
workflow definitions.

[Compose](compose.yaml) runs one Redis broker and one MySQL instance.
Each service has its own schema, user, queue and signing identity.
Replicas of the same service share those resources. The
[launcher](../../scripts/quickstart-distributed.sh) generates temporary
Ed25519 keys before Compose starts. Each instance mounts its service's
private key and the public keyring read-only. [MySQL](../infra/init.sh) provisions
only schemas, tables and database credentials.
