# Adapters

A worker records progress in a [journal](#sql) and sends messages over
one transport. The [SQL transport](#sql-transport) runs on MySQL or
PostgreSQL alone. For broker delivery, use [Asynq](#asynq) with Redis
or the [Kafka adapter](#kafka). The following adapters are Go 1.26+ modules under
`github.com/stremovskyy/relay/adapters/`.

| Module | Integration |
|---|---|
| `adapters/asynq` | `github.com/hibiken/asynq` / Redis |
| `adapters/sql` | MySQL or PostgreSQL message delivery |
| `adapters/kafka` | franz-go / Kafka |
| `adapters/gorm` | GORM binding to the active SQL transaction |
| `adapters/otel` | OpenTelemetry observation and trace propagation |

For a [local checkout](../README.md#use-relay-in-a-service), add a
[`replace` directive](https://go.dev/ref/mod#go-mod-file-replace) for each
adapter alongside the one for the core. For example, run this before
installing the Asynq adapter from the source archive.

```sh
go mod edit -replace github.com/stremovskyy/relay/adapters/asynq=../relay/adapters/asynq
```

## Queue and topic names

Namespace and service IDs start with an ASCII letter, followed by up to
63 ASCII letters, digits, dots, hyphens or underscores. Use the Relay
helpers `relayasynq.Queue(namespace, service)` and
`relaykafka.Topic(namespace, service)` to obtain the exact broker names.
Each returns `(string, error)`. The name includes the namespace length in bytes.
For example, `sales.eu` and `worker` map to
`relay.8.sales.eu.worker`, while `sales` and `eu.worker` map to
`relay.5.sales.eu.worker`.

## Asynq

Create the [Asynq](https://github.com/hibiken/asynq) client and server
in your application. Import `github.com/stremovskyy/relay/adapters/asynq`
as `relayasynq`. Supply the journal, signing keys and service binding
when creating the worker.

```go
redisOpt := asynq.RedisClientOpt{
    Addr:     redisAddress,
    Password: redisPassword,
}
queue, err := relayasynq.Queue("payments", "receipts")
if err != nil { return err }

client := asynq.NewClient(redisOpt)
defer client.Close()

server := asynq.NewServer(redisOpt, asynq.Config{
    Concurrency:     8,
    Queues:          map[string]int{queue: 1},
    ShutdownTimeout: 10 * time.Second,
})
transport, err := relayasynq.NewWithServer(client, server, relayasynq.Config{
    Namespace: "payments",
    Service:   "receipts",
})
if err != nil { return err }

node, err := relay.NewNode(relay.Config{
    Namespace:   "payments",
    Service:     "receipts",
    Store:       journal,
    Transport:   transport,
    Auth:        auth,
}).Service(binding).Build()
if err != nil { return err }
return node.Serve(ctx)
```

Use the queue name returned by `relayasynq.Queue`. The adapter cannot
inspect a running server's queue map, so test the route end to end.
Set concurrency, TLS, Sentinel, health checks, retries and logging in Asynq.

The adapter calls [`Start` and `Shutdown`](https://github.com/hibiken/asynq/blob/v0.26.0/server.go).
Give each worker a fresh server. Close the client after `Stop` or `Serve` returns.

The task type is `relay.envelope.v2`. The adapter sets a 15-second task
timeout by default (`DeliveryTimeout`) and allows ten Asynq retries.
A task timeout applies to message acceptance, independently of the
[handler attempt timeout](OPERATIONS.md#runtime-limits).
For unauthorized envelopes the handler returns Asynq’s `SkipRetry`.
The Asynq handler acknowledges messages after the receiver commits them.
If you host `Handler` separately, run a Relay worker to process the journal.

The adapter omits `Unique` and fixed task IDs so that archived tasks cannot
suppress redelivery. The journal handles duplicates. Configure [Redis persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/),
replication, ACLs and TLS on your deployment.

## SQL

`sqlstore.New(db, dialect)` uses `database/sql` without importing a driver.
Create the journal once on the writer using the schema for your database.
Choose [MySQL](../store/sqlstore/schema/mysql.sql),
[PostgreSQL](../store/sqlstore/schema/postgres.sql) or
[SQLite](../store/sqlstore/schema/sqlite.sql). Workers read, insert and
update `relay_state` and read and insert `relay_pages`. `Store.Check` verifies
the required columns in both tables without changing the schema.

### Custom journals

Implement [store.Store and store.Transaction](../store/store.go). Run an
update callback at most once per call. It may execute application SQL.
Use one clock for `Transaction.Now` and `Store.Due`. Preserve the record key
and update the revision on commit. Implement `Transaction.AppendPage`,
`Transaction.ReadPage` and `Store.ReadPage`. Appends return consecutive IDs starting at one per run.
A transaction reads its pending appends. Only a successful commit publishes
those pages, the new `Record.PageCount` and the root revision. Committed pages
are immutable and must remain readable with their original run key.

Implementing the optional `store.PrefixReader` lets `Status` request at most
16 KiB of record data for indexed runs. Return metadata and the prefix from
one consistent read. Keep partial records out of write paths. Custom stores
without prefix reads use `Store.Get`. Implement `store.ChangeReader` to
let `Wait` skip an unchanged payload while still returning its metadata.

### SQL transactions and indexes

Business changes must use the same transaction provided by Relay when atomicity
with a checkpoint or completion is required. [Local SQL](LOCAL_SQL.md) defines
those boundaries. SQL journal recovery must not depend on Redis retaining every
already accepted command.

The `relay_due` index matches the scheduler's namespace and service filters
and its ordering by wake time, run ID and tenant. The supplied create scripts
leave an existing index unchanged. Use a fresh disposable database when
benchmarking a revised index.

### Test and development stores

[Quickstart](../examples/quickstart/main.go) uses the root module's
[`adapters/memory`](../adapters/memory/config.go) package.

```go
node, err := relay.NewNode(memory.Config("quickstart")).Service(mathService).Build()
if err != nil { return err }
calculator, err := relay.Register(node, sumOfSquares)
if err != nil { return err }
```

Each call to `memory.Config` creates a fresh journal and queue in the current
process and sets `UnsafeDevelopment`. Use it only for tests and isolated
examples. Workers in other processes cannot share this state.

The file store requires a Unix-like system and holds an exclusive directory
lock for a single development process.
Use a SQL journal for multiple replicas. Both local stores keep
a queue of active deadlines per namespace and service. The file store rebuilds
these queues on open from the committed records.

## SQL transport

All services exchanging messages need access to **the same queue database**.
Their journals may use separate writer pools or databases. For a single
writer, install both schemas below. With separate writers, install the
journal schema on each service writer and the queue schema once on the
shared writer.

| Database | Journal tables | Queue table |
|---|---|---|
| MySQL | [relay_state and relay_pages](../store/sqlstore/schema/mysql.sql) | [relay_messages](../adapters/sql/schema/mysql.sql) |
| PostgreSQL | [relay_state and relay_pages](../store/sqlstore/schema/postgres.sql) | [relay_messages](../adapters/sql/schema/postgres.sql) |

Grant the transport SELECT, INSERT, UPDATE and DELETE on `relay_messages`.
Keep journal permissions scoped to each service. The application owns the
pools. The journal and transport share a dialect type. SQLite supports the
journal only.

This example shares one writer pool between the journal and queue.
Use the same namespace in `relaysql.New` and `relay.NewNode`.

```go
dialect := sqlstore.PostgreSQL // or sqlstore.MySQL
journal, err := sqlstore.New(db, dialect)
if err != nil { return err }

queue, err := relaysql.New(db, dialect, relaysql.Config{Namespace: namespace})
if err != nil { return err }
if err := journal.Check(ctx); err != nil { return err }
if err := queue.Check(ctx); err != nil { return err }

node, err := relay.NewNode(relay.Config{
    Namespace:   namespace,
    Service:     service,
    Store:       journal,
    Transport:   queue,
    Auth:        auth,
}).Service(binding).Build()
if err != nil { return err }
return node.Serve(ctx)
```

Import `relaysql "github.com/stremovskyy/relay/adapters/sql"` and
`"github.com/stremovskyy/relay/store/sqlstore"`.

The adapter routes opaque bytes by namespace and destination service. Relay
verifies signatures, checks operation contracts and owns inbox/outbox state.
Use the regular journal-only client to accept work without a consumer.

A consumer checks an idle queue every 100 ms by default (`PollInterval`).
Competing receivers claim a message by advancing its attempt counter before
calling Relay. No database connection stays reserved during acceptance.
The adapter deletes an accepted message only if its attempt still owns it.
An interrupted or failed acceptance becomes eligible again after the lease
(default 3 seconds). Set the SQL transport's `Lease` to cover acceptance
and ACK publication. This delivery lease is independent of the worker's
renewable task lease. An expired delivery can be received again.
Handlers execute later from the journal. The consumer retries recognized
connection and transaction failures with jittered backoff capped at five
seconds. The node calls `queue.Check` during startup. Schema, permission
and unclassified errors during consumption reach `Serve` or `Stop`.
Fix the cause before restarting the worker.

`queue.Check(ctx)` checks connectivity and columns without DDL. Verify
write permissions with a delivery test. `queue.Health()` reports the last
successful poll (including an empty queue), accepted and removed delivery,
and failure as `LastPoll`, `LastDelivery` and `LastFailure`. These timestamps
are local to the transport instance. Zero means the event has not occurred.

Byte-identical publications to one queue share a pending row. After removal,
a repeat publication can elicit a lost ACK. Delivery can repeat after a
crash or lease expiry. An unauthorized envelope is parked with
`available_at IS NULL`. Monitor those rows and remove them under your
retention policy. Treat queue payloads as sensitive and restrict access
to the shared writer. Signing does not encrypt data.

## Kafka

Import `github.com/stremovskyy/relay/adapters/kafka` as `relaykafka`.
Pass `relaykafka.Config{Namespace: namespace, Brokers: brokers}` to
`relaykafka.New`. The adapter derives the topic with `relaykafka.Topic`
and appends `.workers` to that topic for the consumer group. Supply TLS,
SASL and client metrics through `Config.Options`. After `node.Stop()` or
`node.Serve(ctx)` returns, call `transport.Close()` to release the producer.

The consumer polls up to 32 available records and accepts them sequentially.
It commits the accepted offsets together before allowing a rebalance. If an
acceptance fails, only the records before that failure are eligible for commit.
A crash or offset commit failure can redeliver the batch. The journal inbox
must remain available for deduplication.

A fetch, acceptance or commit error ends the consumer and propagates to
`Serve` or `Stop`. Check the underlying error before restarting the worker. A
problematic record can block later offsets. Monitor lag and configure
topic durability and access controls outside Relay.

## GORM and OpenTelemetry

- **GORM**. Pass the writer to `gorm.Store`. Inside an atomic handler use
  `gorm.In(tx, base)` with that same database. For a named checkpoint use
  `gorm.Local`. The [bridge](../adapters/gorm/gorm.go) attaches the GORM
  session to the supplied transaction. Return errors to Relay and let
  Relay commit or roll back.
- **OpenTelemetry**. Create an observer with `otel.New(tracer, meter)` and
  assign it to `relay.Config.Observer`. To carry trace context, also set
  `relay.Config.Propagation` to `otel.Propagation{}`. Only `traceparent` and
  `tracestate` are forwarded. See [troubleshooting](SUPPORT.md#find-the-failing-step)
  for span attributes and metrics. Test exporter delivery separately.
