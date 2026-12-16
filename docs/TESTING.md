# Testing

Start in the repository root. Use the smallest check that covers your change.

| Check | What it exercises | Prerequisites |
|---|---|---|
| `go test -v quickstart_test.go` | One workflow and a retry in memory | Go 1.23+ |
| `make check-core` | Core tests, race detector, formatting, Quickstart, lint and documentation checks | Go, Bash, Make, Python 3.9+ and a C compiler |
| `make check` | All of the above plus dependency verification, vet and test compilation in all nested modules | Go 1.26+ and the pinned dependencies |
| `make check-consumer` | Quickstart, retry test and installed generator in a separate module | Run `make check` first |
| `make check-security` | Toolchain and known vulnerabilities in all modules including tests | [Security prerequisites](#security) |
| `make quickstart` | [Sum of squares](../examples/quickstart/main.go) in one process | Go 1.23+ and Make |
| `make quickstart-distributed` | [Two HTTP callers, two square workers and a sum worker](../examples/distributed/README.md) with Redis and MySQL | Docker Compose and Make |
| `make check-distributed` | Caller failover, HTTP idempotency and schema isolation on a disposable stack | Docker Compose, Make and Python 3.9+ |
| `make genesis` | [Interactive 3D simulation](../examples/genesis/README.md) with independently scalable caller, tree and gravity services | Docker Compose, Bash, Make and Python 3.9+ |
| `make check-genesis` | Lose a cached octree mid-step, recover, rescale all three services and compare trajectories | Same as Genesis |
| `make prism` | [Interactive ray tracing](../examples/prism/README.md) with nested workflows and seven scalable worker groups | Same as Genesis |
| `make check-prism` | Compare all four ray levels, recover from caller loss and check scalar calls, Stop and timeout | Same as Genesis |
| `make virtualcpu` | [Virtual CPU](../examples/virtualcpu/README.md) with Redis and PostgreSQL | Same as Genesis |
| `make check-virtualcpu` | Run all 13 levels, replay, recover the queue and verify scaling and RV32IM assembly | Same as Genesis |
| `make check-chaos` | Inject four worker faults into each distributed example and verify the results | Docker Compose v2 with Linux containers, Bash, Make and Python 3.9+ |
| `make external` | Integration tests with the race detector, rejecting skipped backend tests | [Four disposable services](#external-modules) |

## Worker failure drills

Start one demo with `CHAOS=1` and keep it busy. The first fault is scheduled
after eight seconds. The launcher then chooses a fault, a role and one running
replica every 10–19 seconds. `CHAOS_SERVICE` narrows the selection to one role.
The terminal prints the role and container ID. Ctrl+C removes the stack.
Omit `CHAOS` for normal operation.

| Command from the repository root | What to observe |
|---|---|
| `CHAOS=error CHAOS_SERVICE=sum make quickstart-distributed` | Submit a fresh key. The next handler returns a retryable error and Relay schedules another attempt on the same run. |
| `CHAOS=crash CHAOS_SERVICE=tree make genesis` | Press Run. A worker exits with code 70 after claiming a task. The launcher restarts the process. Relay can reclaim the task once its 3-second lease expires. |
| `CHAOS=delay CHAOS_SERVICE=trace make prism` | Start a large render. Docker pauses a replica for 2–4 seconds, then resumes it. Other replicas can still claim work. |
| `CHAOS=network CHAOS_SERVICE=xor make virtualcpu` | Start a new program. Docker disconnects the replica from its private database and broker network for 2–4 seconds, then reconnects it. |

Eligible workers are `square` and `sum`, `tree` and `gravity`, the six Prism
roles from `camera` through `scalar` including `film`, and the ten CPU gates in
lowercase. The [host controller](../scripts/chaos.py) uses only the current
demo project. Containers receive no Docker socket. Callers, databases,
brokers and the assembler stay up. The [handler wrapper](../examples/infra/chaos/chaos.go)
arms at most one pending error or crash per process. An idle worker will
consume it on its next attempt. A pause or disconnect takes effect immediately.

`make check-chaos` runs a repeatable sequence on one required worker per demo
(`sum`, `tree`, `camera`, `xor`). For one example, use
`CHAOS=check make check-prism`. The checks verify a second attempt with the
same run ID after errors and crashes, and pending Redis work during pauses
and network loss. They compare the sum, star positions, pixel bytes or CPU
result. Four default leases span about 12 seconds. Repeated random
failures can still exhaust a deadline or retry budget. A handler that updates
an external system needs its own idempotency guarantee.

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
database. The scanner loads tests with the SQLite tag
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

Export these settings in the shell running `make external`.
The values below match the ports and disposable credentials in CI.
Adapt them to your own test services first.

```sh
export REDIS_ADDR=127.0.0.1:6379
export KAFKA_BROKERS=127.0.0.1:9092
export MYSQL_DSN='root:integration-only@tcp(127.0.0.1:3306)/relaytest?parseTime=true'
export POSTGRES_DSN='postgres://postgres:integration-only@127.0.0.1:5432/relaytest?sslmode=disable'
make external
```

Verification uses read-only module mode. For an intentional dependency
update, `make bootstrap-external` runs `go mod tidy` and `go mod verify`
in every nested module. Review `go.mod` and `go.sum` changes explicitly.

## Journal benchmarks

Use disposable MySQL and PostgreSQL databases configured with `MYSQL_DSN`
and `POSTGRES_DSN`. The SQLite test driver needs CGO and SQLite headers.
The benchmark creates the tables and leaves the SQL records in place.
Each backend runs the same local collection, verifies result order and reports
commits and pages per run. The timed path runs from `Submit` through `Wait`.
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
can finish four full windows in five commits after `Submit`. Timeouts,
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
For the execution interval alone, sample process CPU at `Submit` and after
`Wait`, then subtract. Record the RSS high-water mark before requesting
`Snapshot` or `Inspect`. High-water marks include setup and cannot be reset
by subtracting the initial reading. Measure database and broker processes
separately. Keep concurrency, Go version, memory limit and input identical.

## Publication checks

`python3 scripts/check-public.py` checks Markdown links, heading fragments
and paired code fences. Use relative paths for local links. Targets must
stay inside the repository and outside directories excluded from packaging.
The script skips HTTP, HTTPS and email links. It also checks example imports and
matches the Go version constant to `VERSION`.

Packaging tests cover checksums, permissions, symlinks and secret files.

Record tools, commands, skipped cases and infrastructure versions in release
evidence. Keep workstation logs and credentials out of source packages.
See the [release process](RELEASING.md).

## Remote result exchange

With the [external services](#external-modules) available, run the same
two-service workflow on the memory, file, SQLite, PostgreSQL and MySQL
journals. Use disposable databases.

```sh
go -C integration/sql test -tags relay_sqlite_test -run '^$' -bench BenchmarkRemoteEach -benchtime=2x -count=3 -benchmem -cpu 1
```

The provider returns 3 KiB of binary data per item in windows of 8 and 32.
`Tick` drives the workflow over the in-memory transport, one handler per
pass. The benchmark counts committed record updates, the sum of encoded
record bytes written, and the count and size of Relay envelopes including
ACKs. It excludes database framing, broker overhead and signing. The
coalescing interval uses the store clock, so results vary by backend.
To isolate a local consumer of large paged results, run
`go test -run '^$' -bench '^BenchmarkEachConsumer$' -benchmem -count=3 .`.
The benchmark uses 256 blocks of 6 KiB. The metric `root-B/op` measures
the retained root record. It excludes immutable pages. The standard
`B/op` metric includes transient allocations.

Use [Genesis](../examples/genesis/README.md) to measure live replica
scheduling with Redis and MySQL.

### Concurrent providers

With disposable PostgreSQL and MySQL databases configured, run the
same two-provider test on all five journals.

```sh
go -C integration/sql test -race -tags relay_sqlite_test -count=3 -run '^TestDistributedEach$' -v .
```

The test submits 67 items across three windows. It checks input order,
handler counts and the provider view after acknowledgment. It counts
successful store updates across the caller and every provider partition.
The count excludes read queries and transactions that roll back. File
and SQLite tests use temporary storage. Without the external database
DSNs, the corresponding server cases are skipped.

## Clean checkout

The [Quickstart workflow](../.github/workflows/examples.yml) runs
`make quickstart` with `GOPROXY=off` and `CGO_ENABLED=0` on a clean
checkout. It checks that the sum of 5² and 12² is 169. A separate job runs
`make check-distributed`. The [failover test](../scripts/check-callers.py)
kills caller A after both squares have committed, checks the result on B
and on the restarted A and verifies that each operation ran once.
The [operation tests](../operation_test.go) exercise plan-free providers,
windowed calls, duplicate delivery, restart and cancellation before delivery.
The [schema check](../scripts/check-distributed.sh) verifies the same run
ID in each journal and tests all six cross-service reads for access denial.
