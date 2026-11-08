# Sum of squares with Docker Compose

Run this from the repository root with Docker Compose and Make. The first
run builds three Go programs. You need no local Go installation, config
files or credentials.

```sh
make quickstart-distributed
```

A typical run prints the following.

```text
square-1  | 5 squared = 25
square-2  | 12 squared = 144
sum-1     | Adding [25 144] = 169
caller-1  | Sum of squares of [5 12] = 169
```

## Follow one request

The [shared contract](contracts/math.go) defines the input and output types,
the service names and the workflow `Each(Square).Then(Sum)`. Each program
has its own `main.go` and Docker image.

1. [caller](caller/main.go) submits `[5, 12]` and waits up to 30 seconds
   for the result. Its `relay.NewClient` writes to the `sum` journal in
   PostgreSQL. The service name tells Relay which worker will pick up the run.
2. [sum](sum/main.go) owns the run. Relay sends the first step to `square`
   through Asynq and Redis.
3. Two [square](square/main.go) replicas share a queue. They claim individual
   numbers from the journal and return their squares. Either replica can
   take either number. `Each` preserves input order even if 12 finishes first.
4. The `sum` handler adds `[25, 144]`. The caller reads `169` from the journal,
   prints it and exits. Both worker services keep running.

[Worker setup](worker/worker.go) connects PostgreSQL and Redis, configures
message signing and runs each worker until shutdown. One execution slot per
worker and a half-second pause in `square` help show both replicas at work.
A single replica can also process both numbers.

[Compose](compose.yaml) publishes no host ports. Only the workers join the
Redis network and mount the generated signing key. The caller needs write
access to the same PostgreSQL database and namespace as `sum`. This demo
shares a database user and uses one signing key for both workers. Use
separate credentials and [signing keys](../../docs/SECURITY.md) for
independent services.

## Repeat a calculation

The Make target cleans up on exit. To keep the workers running, start the
stack yourself from `examples/distributed`.

```sh
docker compose up --build -d
docker compose wait caller
docker compose logs square sum caller
docker compose exec redis redis-cli SMEMBERS asynq:queues
docker compose exec postgres psql -U relay -c 'SELECT service, run_id FROM relay_state'
```

Expect two queues and two journal rows with the same run ID. Run the caller
again without restarting either worker service.

```sh
docker compose run --rm --no-deps caller
```

To see a single replica handle both numbers, scale down `square` and repeat.

```sh
docker compose up -d --no-deps --scale square=1 square
docker compose run --rm --no-deps caller
docker compose logs square
```

Remove the demo containers and their data when finished.

```sh
docker compose down --volumes --rmi local
```

PostgreSQL uses temporary storage in this example. Stopping its container
discards the journal.
