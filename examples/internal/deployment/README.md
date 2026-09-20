# Run the payment services over HTTP

This optional deployment runs three workers, each with its own MySQL
database and Ed25519 identity. They share Redis for Asynq delivery.
For a checkout with local test gateways, use [make demo-payment](../../payment/README.md#try-it-locally).
The deployment below sends submitted orders to your configured gateways.

## Before you start

Use a disposable machine or local Docker context with Compose v2+, Go
1.26+, OpenSSL and curl. Reserve host ports 8080–8082 and 33060.
If you ran `make setup`, [stop its containers](../../README.md#stop-the-local-servers)
before starting this stack. Both stacks publish MySQL on 33060.

Provide these environment variables in the shell running Compose. Each URL
must be an authorized HTTPS sandbox reachable from the container and
implement the [gateway contract](../../payment/gateway/HTTP.md).

| Worker | Gateway base URL | Gateway token | Host port |
|---|---|---|---|
| banker | `ACQUIRER_URL` | `ACQUIRER_TOKEN` | 8080 |
| receipts | `FISCAL_URL` | `FISCAL_TOKEN` | 8081 |
| notifier | `PUSH_URL` | `PUSH_TOKEN` | 8082 |

The CLI file `examples/.env` is separate. Compose requires all six values
even when starting only MySQL. Keep them out of the repository.

## Start

From the repository root, generate development keys **once**. If you already
have a matching `.relay-keys` directory, keep it. The generator refuses to
overwrite existing keys.

```sh
go run ./cmd/relaykeys -out .relay-keys -services banker,receipts,notifier
```

In the same shell, set the owner of the mounted keys and a fresh API token
(at least 24 bytes without whitespace). Run the rest of these commands in that shell.

```sh
export HOST_UID="$(id -u)" HOST_GID="$(id -g)"
export API_TOKEN="$(openssl rand -hex 32)"
cd examples/internal/deployment
docker compose --env-file /dev/null config --quiet
docker compose --env-file /dev/null up -d --wait mysql redis
docker compose --env-file /dev/null build
docker compose --env-file /dev/null up -d banker receipts notifier
```

On an empty volume, [init.sql](init.sql) creates the databases and loads
the [journal schema](../../../store/sqlstore/schema/mysql.sql). Each user
has SELECT, INSERT and UPDATE on its database. Each service mounts its own
private key and the public trust bundle. The local database passwords are
for this disposable stack only.

## Verify readiness

All routes require exactly one `Authorization: Bearer <API_TOKEN>` header, including `/ready`.
Responses use `Cache-Control: no-store`.
Expect three 204 responses. A connection refusal during startup can be
transient. Check `docker compose --env-file /dev/null ps -a` for exited workers.

```sh
for port in 8080 8081 8082; do
  curl -sS -o /dev/null -w "$port %{http_code}\n" \
    -H "Authorization: Bearer $API_TOKEN" "http://127.0.0.1:$port/ready"
done
```

## HTTP interface

| Request | Service | Successful response |
|---|---|---|
| `GET /ready` | Any | 204 when MySQL and Redis respond. Gateway availability is checked separately. |
| `POST /payments` | Banker only | 202 with `operation_id` after durable acceptance. The payment can still be pending. |
| `GET /operations/{id}` | Any | 200 with that service's local snapshot. Use the returned `operation_id` on the banker first. |

Submit one [payment request](../../payment/contracts/contracts.go) as JSON
(up to 32 KiB, no unknown fields). Send exactly one nonblank
`Idempotency-Key` of up to 512 UTF-8 bytes. If the response is lost, use
the same key and input. Keep snapshots private.

| HTTP status | Meaning |
|---|---|
| 400 | Invalid key, JSON or order |
| 401 | Missing or incorrect API token |
| 404 | No matching route or no run in this service's local journal |
| 409 | Key conflicts with an existing request |
| 503 | Acceptance, a journal read or a readiness check failed |

Compose fixes `RELAY_TENANT=example` and `RELAY_NAMESPACE=payments-native-v2`.
The single bearer token grants access to that tenant. A public checkout
must authorize the customer and method and load trusted prices. For native
processes set `SERVICE`, `DATABASE_DSN`, `RELAY_KEY_ID`, `RELAY_KEY_FILE`,
`RELAY_TRUSTED_FILE` and the remaining [Compose variables](compose.yaml)
separately per process. Native HTTP binds to `127.0.0.1:8080` by default.
Compose sets `HTTP_ADDR=:8080` inside the containers and publishes only on
host loopback. Terminate TLS at a trusted boundary before accepting remote
traffic.

The development key generator and Compose use `dev-1`. Each service must
find its active key ID in its own public key ring and a verification key
for every participant. For [rotation](../../../docs/SECURITY.md#key-rotation)
deploy the overlapping trust bundle first, then restart the signer with
the new key file and matching ID. Keep the old key until messages have drained.

## Stop

From `examples/internal/deployment`, keep the same environment and run

```sh
docker compose --env-file /dev/null down
```

This retains MySQL and Redis volumes. Adding `-v` permanently deletes this
stack's stored data. See [recovery and retention](../../../docs/OPERATIONS.md#retention).
