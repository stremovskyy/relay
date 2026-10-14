# Relay examples

Run any of these commands from the repository root.

| Command | Expected result |
|---|---|
| `go test -v quickstart_test.go` | [One Go file](../quickstart_test.go). Only the sum retries. The two squares run once each. |
| `make quickstart` | [Two workers](quickstart/README.md) compute 3² + 4² = 25, then a [new process](restart/README.md) finishes a saved run. |
| `make demo-batch` | [Each](batch/main.go) retries one item and keeps the input order. |
| `make demo-webhook` | [Await and Signal](webhook/main.go) accept a duplicate approval once. |
| `make demo-workspace` | [Activate a workspace](workspace/README.md) after storage and search finish in parallel. |
| `make demo-payment` | [Checkout](payment/README.md) recovers a lost response and issues a receipt while the notifier is offline. |

[Quickstart](quickstart/contracts/plan.go) uses plain Go. [Payment](payment/contracts/plan.go)
uses generated operations and bindings. [Workspace](workspace/README.md#generate-bindings)
also uses generated plan methods. You can run all three without installing `relaygen`.

The single-file test needs Go 1.23+. The Make commands need Go 1.26+,
Make, Bash and local Docker with Compose v2+. They start MySQL and Redis
on temporary loopback ports, generate a signing key and remove the containers
and volumes on exit. They leave `examples/.env` untouched. The payment demo
uses local HTTP test servers.

## Use a separate Go module

To try the unpublished SDK outside the checkout, start in the Relay root.
This creates a new module in a temporary directory and copies one test.

```sh
(
  set -e
  src="$PWD"
  version="v$(cat VERSION)"
  cd "$(mktemp -d)"
  pwd
  go mod init example.com/calculator
  go mod edit -require="github.com/stremovskyy/relay@$version"
  go mod edit -replace="github.com/stremovskyy/relay=$src"
  cp "$src/quickstart_test.go" .
  go test -v .
)
```

The command prints the path to the new module. Its test uses an in-memory
worker. A service needs a [journal and transport](../docs/ADAPTERS.md) and
[signing keys](../docs/SECURITY.md).

Adapters are separate Go modules. To try `github.com/stremovskyy/relay/adapters/sql`,
require the same version and add a replacement pointing to `$src/adapters/sql`.

## Setup

For repeated runs or IDE debugging, keep MySQL and Redis running between
commands. Setup also requires Python 3.8+. Check `examples/.env` and exported
variables first. `make setup` creates tables in the database selected by
`MYSQL_DSN`. The default ports are 33060 for MySQL and 63790 for Redis.

```sh
make setup
go -C examples run ./quickstart -a 3 -b 4  # 3² + 4² = 25
```

Setup creates a private `examples/.env` on the first run. The other examples
use the same configuration.

```sh
go -C examples run ./batch      # [16 1 9 4]
go -C examples run ./webhook    # APPROVED
go -C examples run ./workspace  # Active workspace <id>
```

Each short example starts its workers, submits one request and exits. The
[shared connection code](internal/local/worker.go) uses native Asynq servers,
Redis and MySQL. For a [provider sandbox](payment/README.md#use-an-authorized-provider-sandbox),
run each payment worker and the client separately.

## Running separately

Use `-service NAME` to run one worker and `-client` to submit through MySQL
with workers running separately. Client commands print a JSON snapshot.
The Quickstart client waits for completion. The payment client prints the
current state and exits. Use `-key` with identical input to reopen a request.
Keep the namespace, tenant and initiating service unchanged. The short
unkeyed demos use fresh queues. Restart keeps a stable namespace.
See the [three-terminal example](quickstart/README.md#run-the-services-separately).

`make examples-doctor` checks connections, signing configuration and journal
columns. `make examples` tests the workflows, including a payment with
loopback HTTP test endpoints. The separate [HTTP deployment](internal/deployment/README.md)
uses its own databases and signing keys.

## Configuration

To use **existing disposable servers**, skip `make setup`. Run `make setup-env`,
edit `MYSQL_DSN` and `REDIS_URL` in `examples/.env`, then run `make setup-existing`.
Use an existing MySQL database where the example user can create tables.
This path needs no Docker. Setup preserves an existing nonempty signing key.

Workers need `MYSQL_DSN`, `REDIS_URL` and `RELAY_HMAC_KEY`. Clients need only
`MYSQL_DSN` for connectivity. Use the same `RELAY_HMAC_KEY` (at least 32
bytes) across the local workers. Setup generates a random key. Leave
`RELAY_NAMESPACE` unset to keep workflows on separate queues. If you
override it, use the same value within a workflow and another value for
unrelated workers. The default `RELAY_TENANT` is `example`.

Process variables override the file, even when empty. Set `RELAY_ENV_FILE`
or pass `-env-file /path/to/.env` to choose another file. Use `-env-file -`
for process variables only. For the Make targets, `RELAY_ENV_FILE=-`
also disables file creation. Use an absolute path for a custom file.
Keep the file private.

### If a command fails

| Error | What to check |
|---|---|
| Missing configuration | Run `make setup` before `go -C examples run`. Check for empty overrides in the terminal or IDE. |
| Port already in use | Use a demo with temporary ports or configure disposable servers with `make setup-existing`. |
| Connection or table error | Run `make examples-doctor`. Check Docker and `MYSQL_DSN` before repeating setup. |

### GoLand

Run the package `github.com/stremovskyy/relay/examples/quickstart` with
`examples/` as the working directory and no arguments. The program finds
the file automatically.

### Stop the local servers

```sh
docker compose --env-file /dev/null -f examples/compose.yaml down
```

This keeps the database and queue volumes. Run `make setup` to start again.
