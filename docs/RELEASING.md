# Release process

Prepare the candidate from a clean checkout. Review the [changelog](../CHANGELOG.md),
`VERSION`, `relay.Version`, the MIT license and all module manifests and
checksums. Keep evidence for each check separate from the source package.

## Required checks

Use a current security patch of Go 1.26 or 1.27. The [security check](TESTING.md#security)
requires at least 1.26.12 or 1.27.5 respectively. Verify the source, the
consumer build and all eight modules from the same checkout.

```sh
RELAY_SQLITE_TEST=1 make check
make check-consumer
make check-security
```

Then exercise both sets of backends. Use separate shells for these steps
unless you configured one disposable environment for both.

1. Follow [external setup](TESTING.md#external-modules) and run `make external`
   with Redis, Kafka, MySQL and PostgreSQL.
2. Follow [example setup](../examples/README.md#setup), run
   `make examples-doctor` and `make examples`. The payment test uses local
   HTTP servers. Check [approved provider sandboxes](../examples/payment/README.md#use-an-authorized-provider-sandbox)
   separately.

Checks leave module files unchanged. Integration tests write to disposable
services. Record the toolchain, dependency and service versions, commands
and results. Missing settings and skipped backends leave verification incomplete.

## Domain and operational review

Record the build checksum, environment, reviewer, time, expected outcome
and observed result for each drill. Keep credentials and payloads out of
the report.

| Drill | Evidence required before approving the deployment |
|---|---|
| Provider timeout and process loss | In an authorized sandbox, verify that lookup resolves the original key without a second charge. Compare the documented retention window with the longest possible replay interval. |
| Cancellation and compensation | Race cancellation with a final claim and an in-flight provider request. Verify the [recorded decision](RECOVERY.md#cancellation) and check which effects require reconciliation or compensation. |
| Database restore | Quiesce writers. Restore the run records, immutable pages, SQL queue if used and all related business rows to an isolated writer. Reconcile missing external history before resuming. Check the original run ID, result ordering, remaining work and duplicate requests. |
| Broker or writer failover | Test the actual replication topology. Measure recovery time and data loss against the service objectives, then confirm leases recover and the outbox drains. |
| Access and rotation | Check tenant and order ownership for reads and writes, least-privilege grants, TLS, key overlap and retirement. Confirm old queued messages survive rotation. |
| Load and retention | Exercise the expected traffic mix, monitor tail latency, pending messages, queue depth and journal growth, and verify the retention policy covers replay. |

Run the provider checks against the authorized sandbox and the failover
drill on the intended replication topology. Record local gateway tests
and same-host restores separately.

## Run the release gate

The [release script](../scripts/release-check.sh) runs both suites in
one shell. Export the following variables.

- `MYSQL_DSN` and `POSTGRES_DSN` for the disposable databases.
- `REDIS_ADDR` and `REDIS_URL` for the test broker, plus `KAFKA_BROKERS`.
- `RELAY_HMAC_KEY` for example workers (at least 32 random bytes).
  Use `RELAY_ENV_FILE=-` for process-only configuration.

After checking the endpoints, run `make setup-existing` to create the example
tables in that MySQL database. Install the reviewed `govulncheck` tool and
record its version and database.
Only after an authorized maintainer approves the domain and operational
review, set `RELAY_DOMAIN_REVIEW_APPROVED` to the exact contents of
`VERSION` without a leading `v`. Keep that approval scoped to this build.

```sh
make release-check
```

The script runs the security scan first. After checking prerequisites and
approval, it runs the core suite with SQLite, examples, external integrations
and consumer build. Tagging and publication are separate steps.

## Module publication

The root module uses `v<VERSION>`. Nested adapters use directory-prefixed tags,
for example `adapters/asynq/v<VERSION>`. Publish compatible core tags before
adapters. `examples` and `integration/sql` are development modules, not required
public dependencies of the library.

Before tagging, run `make check-consumer` after `make check`. The check
stages the core and adapter sources in a temporary file proxy. It builds an
independent Go module with an isolated module cache and runs the single-file
Quickstart test. It then installs the CLI tools and checks the Workspace
bindings with the installed `relaygen`. It reads
third-party dependencies from the Go download cache populated by `make check`.
The candidate's module files and the consumer's module cache stay separate.

After publication, repeat installation from the public module source in a
fresh directory without a workspace or local `replace` directives. Verify
that every adapter tag resolves to the intended core version.

## Source packages

Use a clean checkout without `examples/.env`, `.relay-keys` or private files.
Run the following from the repository root. Output goes to a sibling
directory. `shasum` verifies the ZIP against its companion checksum.

```sh
version=$(cat VERSION)
make package
( cd ../relay-source-archives && shasum -a 256 -c "relay-v$version.sha256" )
```

The [packager](../scripts/package.py) normalizes timestamps and permissions
and generates `MANIFEST-SHA256.txt` inside the ZIP. It rejects symlinks
and recognized secret filenames. Review the file list and contents before
distribution and include the [MIT license](../LICENSE).
