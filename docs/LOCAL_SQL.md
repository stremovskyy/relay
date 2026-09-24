# Local SQL transactions

Choose the boundary that must commit together. All three use the writer
database that holds the service’s journal.

| What needs to be atomic? | Use |
|---|---|
| Accept a new request and insert an application row | [`StartAtomic`](#atomic-acceptance) |
| Save one named result and a business change inside a larger step | [`Local`](#local-checkpoint) |
| Publish a business change and finish the step | [`BindAtomic`](#atomic-publication) |

`Transaction.SQL()` returns the journal's [`*sql.Tx`](https://go.dev/doc/database/execute-transactions).
Use it for every related query. A write through `*sql.DB` can commit separately.
Keep the transaction inside the callback and let Relay commit or roll back.

## Atomic acceptance

```go
run, err := relay.StartAtomic(ctx, node, workflow, key, input,
    func(tx relay.Transaction) error {
        native, err := tx.SQL()
        if err != nil { return err }
        _, err = native.ExecContext(tx.Context(),
            "INSERT INTO requests (tenant, id) VALUES (?, ?)",
            key.Tenant, input.ID)
        return err
    })
```

The application creates the `requests` table. This example uses MySQL
placeholders. If the callback fails, the insert and acceptance roll back
together. After a successful commit, an identical request returns the saved
run and skips the callback.

## Local checkpoint

```go
result, err := relay.Local(call, "reserve.v1",
    func(tx relay.Transaction) (Reservation, error) {
        native, err := tx.SQL()
        if err != nil { return Reservation{}, err }
        return repository.Reserve(tx.Context(), native, input)
    })
```

The business change and named local result share one commit. A later handler
reentry returns that result. Completion of the whole step is a separate,
recoverable commit. Keep the name and captured inputs stable. `Local` cannot
verify changes to arbitrary variables captured by a closure.

Do not call HTTP or nested managed operations inside a SQL callback. Separate
independent business actions into plan steps.

## Atomic publication

Use `relay.BindAtomic` for a handler that takes `relay.Transaction`.
The optional [generator](API.md#optional-code-generation) selects it from the method signature.
For the final step, Relay commits the business rows, workflow result and
outgoing messages together.

The [workspace store](../examples/workspace/mysql/store.go)
updates `workspace_records.state` from `PROVISIONING` to `ACTIVE` with dependency
identities and ownership checks. The generated `Activate` binding uses
`BindAtomic`. A failure rolls back both activation and completion.
For GORM, [bind the session](ADAPTERS.md#gorm-and-opentelemetry) to the supplied transaction.

Calling `Effect`, `Local` or `Await` inside an atomic handler or `StartAtomic`
callback prevents commit even if the callback returns `nil`. Return all SQL
errors to Relay.

## Database responsibilities

Create the [journal tables](ADAPTERS.md#sql) before starting workers. Use the
writer, bounded connection pools and appropriate commit durability settings.
Test failover, isolation and backup restoration against the chosen database.
Use a [managed effect](EFFECTS.md) for a call to an external provider.
