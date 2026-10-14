# Testing

Start in the repository root. Use the smallest check that covers your change.

| Check | What it exercises | Prerequisites |
|---|---|---|
| `go test -v quickstart_test.go` | One workflow and a retry in memory | Go 1.23+ |
| `make check-core` | Core tests, race detector, formatting, generated code, lint and documentation checks | Go, Bash, Make, Python 3.9+ and a C compiler |
| `make check` | All of the above plus dependency verification, vet and test compilation in seven nested modules | Go 1.26+ and the pinned dependencies |
| `make check-consumer` | Independent Quickstart test and installed generator check for Workspace | Run `make check` first |
| `make check-security` | Toolchain and known vulnerabilities in all eight modules including tests | [Security prerequisites](#security) |
| `make quickstart` | Temporary MySQL and Redis, two workers and process restart | Go 1.26+, Bash, Make and local Docker Compose |
| `make examples` | Configured multi-process examples and local payment gateways | [Persistent setup](../examples/README.md#setup) |
| `make external` | Integration tests with the race detector, rejecting skipped backend tests | [Four disposable services](#external-modules) |

## Core

The core module uses Go 1.23+. Root `go test ./...` skips nested modules.
For the full development workflow use Go 1.26+. Optional SQLite tests need
CGO, a C compiler, SQLite headers and libsqlite3.

```sh
make check-core
RELAY_SQLITE_TEST=1 make check-core
go test -count=20 ./...
go test -run '^$' -fuzz FuzzEnvelopeDecoder -fuzztime 30s -parallel 2 .
```

## Security

Choose a patched release toolchain and install the scanner on your PATH.
The source compatibility check on Go 1.23 is separate. The release check
accepts Go 1.26 starting with 1.26.12 and Go 1.27 starting with 1.27.5.
Review [Go security fixes](https://go.dev/doc/devel/release) before each
release and use a newer patch within those branches when available.

```sh
export GOTOOLCHAIN=go1.27.5
go install golang.org/x/vuln/cmd/govulncheck@v1.11.0
make check-security
```

Run with CGO, SQLite headers and network access to the Go vulnerability
database. The scanner loads tests including the SQLite and payment tags
without running them. No backend credentials are needed. Keep the recorded
scanner, Go and database versions with the candidate. Repeat for every
production target and check the built binaries with `govulncheck -mode=binary`.
CI also runs the integration suite on pull requests and pushes to main.
When updating pinned images, review the multi-platform digest and test
the local stacks and CI services together.

## External modules

Use `make external-compile` to verify, vet and compile only the nested
modules. To execute the integrations, provision isolated Redis, Kafka,
MySQL and PostgreSQL instances. The [integration workflow](../.github/workflows/external.yml)
lists the images, ports, Kafka settings and database names used in CI.
The tests create records, queues, topics and tables. The GORM check also
drops its own temporary table. Use disposable databases with those permissions.

Export these settings in the shell running `make external`. This target
does **not** load `examples/.env`. The values below illustrate the local
ports and disposable credentials in the workflow. Adapt them to your
own test services first.

```sh
export REDIS_ADDR=127.0.0.1:6379
export KAFKA_BROKERS=127.0.0.1:9092
export MYSQL_DSN='root:integration-only@tcp(127.0.0.1:3306)/relaytest?parseTime=true'
export POSTGRES_DSN='postgres://postgres:integration-only@127.0.0.1:5432/relaytest?sslmode=disable'
make external
```

Run the [examples](#examples) in a separate shell so the integration
database does not override their local configuration. `make setup` starts
only MySQL and Redis and publishes different host ports.

Verification uses read-only module mode. For an intentional dependency
update, `make bootstrap-external` runs `go mod tidy` and `go mod verify`
in every nested module. Review `go.mod` and `go.sum` changes explicitly.

## Journal benchmarks

Use disposable MySQL and PostgreSQL databases configured with `MYSQL_DSN`
and `POSTGRES_DSN`. The SQLite test driver needs CGO and SQLite headers.
The benchmark creates the tables and leaves the SQL records in place.
Each backend runs the same local collection, verifies result order and reports
commits and pages per run. The timed path runs from `Start` through `Wait`.
No broker traffic is involved. `BenchmarkLargeEach` runs 256, 1,024, 4,096,
16,384 and 65,536 items in separate runs. Each iteration uses one workflow
with default concurrency, a matching fanout limit and integers cycling from
1 through 997 to stay within the input byte limit.

`BenchmarkSQLTransportEach` runs the same local plan with the SQL adapter,
a live consumer and protocol authentication. The `BenchmarkLargeEach` control
uses a test transport. Local plans send no envelopes, so this comparison
measures worker overhead. The distributed integration test checks
delivery and ACKs across a sender restart.
The [timer test](../integration/sql/timer_test.go) parks a step, records an
early callback and starts two replacement workers with independent connection
pools. It checks the number of executions and lookups after recovery.
With the two disposable databases configured, run

```sh
go -C adapters/sql test -race -count=1 .
go -C integration/sql test -race -count=1 -run '^TestSQL(Transport|Timer)' .
go -C integration/sql test -tags relay_sqlite_test -run '^$' -bench '^Benchmark(Large|SQLTransport)Each$/^(mysql|postgres)$' -benchtime=1x -count=3 -benchmem -timeout 30m .
```

For these benchmarks `commits/op` is the average final journal revision
across completed runs. It counts committed run updates, including page writes
in the owning transaction. SQL statements, reads, rollbacks and broker
traffic are separate. With eight slots and fast read-only handlers a run
can finish four full windows in five commits after `Start`. Timeouts,
partial completions and scheduling contention can increase that count.

```sh
go -C integration/sql test -tags relay_sqlite_test -run '^$' -bench '^BenchmarkJournal$' -benchtime=1x -count=5 -benchmem .
go -C integration/sql test -tags relay_sqlite_test -run '^$' -bench '^BenchmarkLargeEach$' -benchtime=1x -count=1 -benchmem -timeout 30m .
go test -run '^$' -bench '^BenchmarkDueQueue$' -benchmem ./store/memory
```

To profile allocations, run one backend per process. From the repository
root, create a temporary output directory outside the checkout.

```sh
work=$(mktemp -d)
go -C integration/sql test -tags relay_sqlite_test -run '^$' -bench '^BenchmarkLargeEach$/^memory$/^4096$' -benchtime=1x -benchmem -memprofilerate=16384 -memprofile="$work/each.pprof" -o "$work/each.test" .
go tool pprof -top -alloc_space "$work/each.test" "$work/each.pprof"
go tool pprof -top -alloc_objects "$work/each.test" "$work/each.pprof"
```

Compare bytes and allocations per workflow in separate unprofiled runs.
Profiles sample the whole process, including setup. Total allocated bytes
measure allocation volume over the run and do not indicate peak heap size.

For CPU profiles and peak resident memory, build the benchmark once,
then launch a fresh process per store, size and repetition. On macOS, use

```sh
work=$(mktemp -d)
go -C integration/sql test -c -tags relay_sqlite_test -o "$work/each.test" .
caseName='^BenchmarkLargeEach$/^memory$/^65536$'
"$work/each.test" -test.run '^$' -test.bench "$caseName" -test.benchtime=1x -test.cpuprofile="$work/each.cpu"
go tool pprof -top -cum "$work/each.test" "$work/each.cpu"
/usr/bin/time -l "$work/each.test" -test.run '^$' -test.bench "$caseName" -test.benchtime=1x -test.benchmem
```

Record user plus system CPU time, elapsed time and maximum resident set
size (bytes on macOS). On Linux use GNU `time -v` and convert KiB to bytes.
These figures cover the test process including startup and verification.
For the execution interval alone, sample process CPU at `Start` and after
`Wait`, then subtract. Record the RSS high-water mark before requesting
`Snapshot` or `Inspect`. High-water marks include setup and cannot be reset
by subtracting the initial reading. Measure database and broker processes
separately. Keep concurrency, Go version, memory limit and input identical.

Use the [batch benchmark](../examples/batch/README.md#measure-the-scheduler)
to compare worker and separate client waits with MySQL and Redis.

## Examples

Use a fresh shell with the [example prerequisites](../examples/README.md#setup).
Verify any existing database settings before creating the tables.

```sh
make setup
make examples-doctor
make examples
```

The script builds all commands. It runs the short examples, checks quickstart
from two working directories, verifies replay and conflicts across processes
and exercises batch retries, SQL activation, post-success notifications,
duplicate webhooks and process restart. A tagged test runs the three payment
roles with Asynq, Redis, MySQL and loopback HTTP gateways. The
[HTTP deployment](../examples/internal/deployment/README.md) is compiled separately.

Run the gateway and payment recovery tests with `go -C examples test ./payment/...`.
Local HTTP servers in `_test.go` files exercise request and response handling.
Review each third-party gateway separately before deployment.

## Publication checks

`python3 scripts/check-public.py` checks Markdown links, heading fragments
and paired code fences. Use relative paths for local links. Targets must
stay inside the repository and outside directories excluded from packaging.
The script skips HTTP, HTTPS and email links. It also checks worker setup
and rejects test-only dependencies in example applications.

Packaging tests cover checksums, permissions, symlinks and secret files.

Record tools, commands, skipped cases and infrastructure versions in release
evidence. Keep workstation logs and credentials out of source packages.
See the [release process](RELEASING.md).

## Clean checkout

The [native examples workflow](../.github/workflows/examples.yml) checks
the squares, their sum, the resumed result and cleanup of the temporary stack on a fresh
checkout. It verifies that `make quickstart` leaves no `examples/.env` and
that repeating `make setup-env` preserves the generated signing key after
`make setup`. It then runs `make examples` without exported application
credentials and exercises a journal-only client with no broker settings.

The dotenv tests check file discovery, explicit paths, precedence, permissions,
key preservation and redacted parser errors. Use `make examples-doctor` to
check connections and journal columns.
