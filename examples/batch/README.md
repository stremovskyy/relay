# Retry one item

[Each](main.go) squares `[4, 1, 3, 2]`. The handler asks Relay to retry
the first attempt for 3. The other items keep their results and the
output stays in input order.

```sh
make demo-batch
# [16 1 9 4]
```

## Measure the scheduler

Benchmarks need [persistent MySQL and Redis](../README.md#setup).
Run the benchmark from the repository root.

```sh
go -C examples test -run '^$' -bench '^Benchmark(Each|ClientWait)$' -benchtime=1x -count=5 ./batch
```

`BenchmarkEach` measures `Start` through `Wait` on one worker for 1, 16, 64
and 256 items. `BenchmarkClientWait` keeps `Start` on the worker and waits
on a separate journal-only client for 1 and 256 items. Both check result
order with default worker concurrency.

Each run reports committed updates, bytes written and total bytes read
from the root record and committed pages. Total reads include `wait-B/op`.
The `wait-reads/op` count includes polls that returned no payload. These metrics exclude SQL framing and database internals. Each
benchmark uses a fresh namespace and leaves records in the disposable
database.
