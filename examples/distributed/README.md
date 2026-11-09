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

1. [caller](caller/main.go) starts a Relay node without any handlers.
   It saves `[5, 12]` and the outgoing messages in its own MySQL journal.
   Relay delivers the start messages to `square` and `sum` through Redis.
2. Two [square](square/main.go) replicas share a queue and the `square`
   schema. They claim individual items and send their results to `sum`.
   Either replica can take either number. `Each` preserves input order.
3. [sum](sum/main.go) adds `[25, 144]` and sends the final status and
   result back to `caller` through Redis.
4. `run.Wait(ctx)` reads the result from the `caller` journal. The caller
   prints `169` and exits. The workers keep running until shutdown.

## What each service owns

[Compose](compose.yaml) starts one MySQL instance and one Redis broker.
Each service has a separate MySQL user, schema and Ed25519 signing key.
Only the two replicas of `square` share a service identity.

| Service | MySQL schema | Asynq queue | Instances |
|---|---|---|---|
| `caller` | `caller` | `relay.4.math.caller` | 1 |
| `square` | `square` | `relay.4.math.square` | 2 |
| `sum` | `sum` | `relay.4.math.sum` | 1 |

[Node setup](worker/worker.go) connects each process to its own journal
and configures Asynq and signature verification. One execution slot per
replica and a half-second pause in `square` help show both replicas at work.

For this demo, [MySQL initialization](init.sh) creates the schemas, applies
the [Relay tables](../../store/sqlstore/schema/mysql.sql) and runs `relaykeys`
once. Each process mounts its own credentials and the public keyring
read-only. No ports are published. In production, provision each service’s
[signing key](../../docs/SECURITY.md) through your secret manager.

## Repeat a calculation

The Make target cleans up on exit. To keep the workers running, start the
stack yourself from `examples/distributed`.

```sh
docker compose up --build -d
docker compose wait caller
docker compose logs square sum caller
docker compose exec redis redis-cli SMEMBERS asynq:queues
docker compose exec -T mysql bash -s < ../../scripts/check-distributed.sh
```

Expect three queues. The last command checks that each service sees the
same run ID in its own journal and cannot read the other two journals.
Run the caller again without restarting either worker service.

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

The named volumes hold the journals and credentials across restarts.
`--volumes` deletes them and resets the example.
