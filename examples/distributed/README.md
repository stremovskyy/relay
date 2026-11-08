# Sum of squares with Docker Compose

Run this from the repository root with Docker Compose and Make.
The first run builds the Go image. No local Go installation, config files
or credentials are needed.

```sh
make quickstart-distributed
```

A typical run prints the following.

```text
square-1  | 5 squared = 25
square-2  | 12 squared = 144
sum-1     | Adding [25 144] = 169
sum-1     | Sum of squares of [5 12] = 169
```

The two replicas share one queue. Either can take either number.
`Each` preserves input order even if 12 finishes first. The demo gives
each worker one execution slot and pauses each square for half a second
to make the parallel work visible. A single replica can also do both.

## Follow the calculation

1. In [main.go](main.go), `sum` registers the workflow, starts its worker
   and submits `[5, 12]` once.
2. Asynq delivers the workflow messages through Redis. The two `square`
   processes share the same service name and PostgreSQL journal. They
   claim individual items of `Each(square)` from that journal.
3. `Then(sum)` runs on the `sum` service once both results arrive. The
   submitting process waits for the result and prints `169`.

[config.go](config.go) shows the SQL store, Redis queues and HMAC setup.
The [Compose file](compose.yaml) runs PostgreSQL and Redis on an internal
network with no host ports. A short-lived setup container generates the
database password and the shared signing key. All processes in this demo
trust one another. Use separate credentials and [signing keys](../../docs/SECURITY.md)
for independent services.

## Inspect a run

The Make target cleans up on exit. To keep the stack running, use these
commands from `examples/distributed` instead.

```sh
docker compose up --build -d
docker compose wait sum
docker compose logs square sum
docker compose exec redis redis-cli SMEMBERS asynq:queues
docker compose exec postgres psql -U relay -c 'SELECT service, run_id FROM relay_state'
```

Expect two service queues and two journal rows with the same run ID.
The `sum` container exits after printing the answer. The workers stay up.
To see one replica handle both items, stop the other replica and run `sum` again.

```sh
docker compose up -d --no-deps --scale square=1 square
docker compose run --rm --no-deps sum
docker compose logs square
```

Remove the demo containers and their data when finished.

```sh
docker compose down --volumes --rmi local
```

PostgreSQL uses temporary storage in this example. Stopping its container
discards the journal.
