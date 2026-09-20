# Security model

Workers authenticate messages from other services. The application
authorizes users to start, read or change a run. Report suspected
vulnerabilities [privately](../SECURITY.md).

## Service identity

Use the [security package](../security/security.go) to configure `relay.Config.Auth`.
Receivers verify the signature and check whether the sender may perform
the requested protocol action. The signed message includes the namespace,
source, destination, tenant, run, plan hash and payload.

| Constructor | Who can sign for a service? | Example |
|---|---|---|
| `security.NewEd25519` | Holders of that service’s private key. Receivers need only its public key. | [Separate payment services](../examples/internal/deployment/README.md) |
| `security.NewHMAC` | Anyone with its signing or verification secret. Use at least 32 bytes per secret. | [Local workers](../examples/internal/local/worker.go) in one trust domain |

Both constructors take trusted keys indexed by service and key ID. The
local CLI workers share a generated HMAC secret. No default signing secret
or private key ships with the SDK. Reserve `UnsafeDevelopment` for isolated
tests such as the [Go-only introduction](../quickstart_test.go).

Signatures provide no confidentiality or availability. Protect broker
and database connections, credentials, stored data and backups. A broker
administrator can delay delivery or read plaintext. A valid signature
cannot confirm the outcome of a provider operation.

## Key rotation

Use a fresh key ID for each rotation. The constructors reject a configured
verification key that disagrees with the active signing key for the same
service and ID. Ed25519 also checks the private key's embedded public half.

1. Distribute the new verification key to all receivers.
2. Rebuild nodes with the new keyring and switch the signer to the new key ID.
3. Retain old verification keys through the delivery and replay horizon.
   Relay signs pending outbox messages on send. Messages already queued
   can still have older signatures.

Use `relaykeys` only for [local development](../examples/internal/deployment/README.md#start).
Manage production keys through the deployment’s secret management process.

## API authorization

Derive the tenant and permitted run and step IDs from trusted context.
Authorize submissions, reads, exports, cancellation, resume and signals.
Enforce domain uniqueness separately to prevent submitting the same order
under multiple request keys.

A [journal-only client](API.md#journal-only-clients) has writer access and
can submit work without a broker connection or signing key. Isolate that
credential. Authenticate callback senders before recording a [signal](EFFECTS.md#signals).

## Data handling

- Keep card data, credentials and unnecessary personal information out of
  workflow inputs and results. Services can persist and forward these values.
- `Snapshot` can include business results. `Inspect` omits the result but
  includes private IDs and step details. Review the [diagnostic export](SUPPORT.md#report-a-problem)
  before sharing it.
- Keep raw gateway bodies and tokens out of logs and failure codes.
  The [OpenTelemetry adapter](ADAPTERS.md#gorm-and-opentelemetry) includes
  run and step identifiers in spans. Metrics omit those identifiers.
  Only bounded `traceparent` and `tracestate` values propagate.

## Payment gateway example

Configure the [gateway](../examples/payment/gateway/HTTP.md) with a trusted
base URL and token. The [HTTP deployment](../examples/internal/deployment/README.md#http-interface)
uses a single bearer token for one configured tenant. Implement per-user
authorization and trusted pricing before exposing a checkout to customers.
