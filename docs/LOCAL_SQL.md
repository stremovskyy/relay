# Local SQL transactions

Choose the boundary that must commit together. All three use the writer
database that holds the service’s journal.

| What needs to be atomic? | Use |
|---|---|
| Accept a new request and insert an application row | [`SubmitAtomic`](#atomic-acceptance) |
| Save one named result and a business change inside a larger step | [`Local`](#local-checkpoint) |
| Publish a business change and finish the step | [`BindAtomic`](#atomic-publication) |

`Transaction.SQL()` returns the journal's [`*sql.Tx`](https://go.dev/doc/database/execute-transactions).
Use it for every related query. A write through `*sql.DB` can commit separately.
Keep the transaction inside the callback and let Relay commit or roll back.

## Atomic acceptance

Register the workflow at startup with `requests, err := relay.Register(node, workflow)`.
For each request, supply a stable key before calling `SubmitAtomic`.

```go
request := requests.ForTenant(tenant).WithKey(input.ID).WithInput(input)
run, err := request.SubmitAtomic(ctx,
    func(tx relay.Transaction) error {
        native, err := tx.SQL()
        if err != nil { return err }
        _, err = native.ExecContext(tx.Context(),
            "INSERT INTO requests (tenant, id) VALUES (?, ?)",
            tenant, input.ID)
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

For a local operation, `.BindAtomic` registers a handler that takes
`relay.Transaction` and marks the step atomic in the plan.

```go
storage := relay.NewService("storage")
activate := relay.NewOperation[Request, Result](storage, "activate").
    BindAtomic(activateHandler)
```

For a [shared contract](API.md#shared-contracts), declare `.Atomic()` in the
contract package and call `contracts.Activate.On(storage).BindAtomic(activateHandler)`
in each worker.

The optional [generator](API.md#optional-code-generation) selects it from the method signature.
For a final step on the caller, Relay commits the business rows, workflow
result and outgoing messages together. For a remote step, the provider
commits the business rows and outgoing reply. The caller records workflow
completion when it accepts that reply.

For example, an `Activate` handler can verify ownership and update a
workspace from `PROVISIONING` to `ACTIVE`. If the transaction fails, both
activation and workflow completion roll back.
For GORM, [bind the session](ADAPTERS.md#gorm-and-opentelemetry) to the supplied transaction.

Calling `Effect`, `Local` or `Await` inside an atomic handler or `SubmitAtomic`
callback prevents commit even if the callback returns `nil`. Return all SQL
errors to Relay.

## Database responsibilities

Create the [journal tables](ADAPTERS.md#sql) before starting workers. Use the
writer, bounded connection pools and appropriate commit durability settings.
Test failover, isolation and backup restoration against the chosen database.
Use a [managed effect](EFFECTS.md) for a call to an external provider.
