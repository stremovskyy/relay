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

Only [caller/main.go](caller/main.go) defines the calculation.

```go
sumOfSquares := relay.Pipe[[]int, int]("sum-of-squares").
    Each(contracts.Square).
    Then(contracts.Sum).
    MustBuild()
```

The [shared contracts](contracts/math.go) describe the two operations.
A provider binds a handler and serves its queue. It can handle the same
operation for another workflow without a code change.

1. The caller records `[5, 12]` in its journal and sends a batch of two
   square operations through Redis.
2. The [square](square/main.go) replicas share a queue and a journal.
   Either replica can claim either number. They return results to the caller.
3. The caller assembles `[25, 144]` in input order and sends it to
   [sum](sum/main.go). That worker returns `169` to the caller.
4. The caller commits the result. `run.Wait(ctx)` reads it from the
   caller's journal. The program prints `169` and exits.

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

The [launcher](../../scripts/quickstart-distributed.sh) runs `relaykeys`
before Compose starts. It uses local Go when available, or a disposable
Go toolchain container. Each service mounts its own signing key and the
public keyring read-only. [MySQL initialization](init.sh) provisions only
the database accounts, schemas and [tables](../../store/sqlstore/schema/mysql.sql).
No ports are published. Use a secret manager for production [signing keys](../../docs/SECURITY.md).

## Repeat a calculation

The Make target cleans up on exit. To keep the workers running, use the
following commands with Go 1.23+ from `examples/distributed`. Generate
the demo keys once. The private temporary directory lets Compose mount
individual files for containers that run under a different user ID.

```sh
export RELAY_KEYS_DIR="$(mktemp -d)"
go -C ../.. run ./cmd/relaykeys -services caller,square,sum -out "$RELAY_KEYS_DIR"
chmod 0444 "$RELAY_KEYS_DIR"/*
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
rm "${RELAY_KEYS_DIR:?}/caller.key" "$RELAY_KEYS_DIR/square.key" "$RELAY_KEYS_DIR/sum.key" "$RELAY_KEYS_DIR/trusted.json"
rmdir "$RELAY_KEYS_DIR"
unset RELAY_KEYS_DIR
```

The named volumes hold the journals and database credentials across restarts.
`--volumes` deletes them and resets the example.
