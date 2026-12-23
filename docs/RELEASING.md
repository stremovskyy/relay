# Release process

Prepare the candidate from a clean checkout. Review the [changelog](../CHANGELOG.md),
`VERSION`, `relay.Version`, the MIT license and all module manifests and
checksums. Keep evidence for each check separate from the source package.

## Required checks

Use a current security patch of Go 1.26 or 1.27 and install the scanner
described in the [testing guide](TESTING.md#security). Run both checks from
the checkout you plan to release.

```sh
RELAY_SQLITE_TEST=1 make check
make check-security
```

Follow [external setup](TESTING.md#external-modules) and run `make external`
with Redis, Kafka, MySQL and PostgreSQL. Check provider integrations
separately in approved sandboxes.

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

Record the reviewer’s approval against the commit and source archive
checksum before tagging the release.

## Module publication

The root module uses `v<VERSION>`. Nested adapters use directory-prefixed tags,
for example `adapters/asynq/v<VERSION>`. Publish compatible core tags before
adapters. The nested modules under `integration` and `examples` are for
development only.
The in-memory Quickstart belongs to the root module.

Before tagging, build a separate Go module against the candidate using
the [local checkout instructions](../README.md#use-relay-in-a-service).
Add a local replacement for each [adapter](ADAPTERS.md) used by that consumer.

After publication, repeat installation from the public module source in a
fresh directory without a workspace or local `replace` directives. Verify
that every adapter tag resolves to the intended core version.

## Source packages

Review the files tracked in the release commit for credentials, symlinks
and generated binaries. From a clean checkout of that commit, create the
ZIP and its checksum in the parent directory.

```sh
version=$(cat VERSION)
archive="relay-v$version.zip"
(umask 022 && git archive --format=zip --prefix=relay/ --output="../$archive" HEAD)
(cd .. && shasum -a 256 "$archive" > "relay-v$version.sha256")
(cd .. && shasum -a 256 -c "relay-v$version.sha256")
```

The ZIP contains the tracked tree, including the [MIT license](../LICENSE).
Check the archive contents and run Quickstart from the extracted copy
before uploading it.
