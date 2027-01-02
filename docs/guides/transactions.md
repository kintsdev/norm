## Transactions

Two approaches:

```go
// Scoped function
_ = db.Tx().WithTransaction(ctx, func(tx norm.Transaction) error {
  tr := norm.NewRepositoryWithExecutor[User](db, tx.Exec())
  return tr.Create(ctx, &User{Email: "x@y", Username: "x", Password: "pw"})
})

// Manual begin/commit
tx, err := db.Tx().BeginTx(ctx, &norm.TxOptions{})
if err == nil {
  tr := norm.NewRepositoryWithExecutor[User](db, tx.Exec())
  _ = tr.Create(ctx, &User{Email: "y@y", Username: "y", Password: "pw"})
  _ = tx.Commit(ctx)
}
```

Within a transaction, use `tx.Exec()` with the builder or repository to ensure statements run on the transaction.

A repository created this way runs everything on the transaction: reads see its uncommitted rows, and `CreateBatch` (as a savepoint) and `CreateCopyFrom` commit or roll back with it.

`TxOptions` select the isolation level and read-only mode; what you leave out keeps the default of the server:

```go
tx, err := db.Tx().BeginTx(ctx, &norm.TxOptions{Isolation: pgx.RepeatableRead, ReadOnly: true})
```

`WithTransaction` rolls back when the function returns an error or panics. An error of the commit itself, such as a deferred constraint, is returned as an `ORMError`.

Statements in a transaction are never retried one by one, see [Retries](retries.md). To retry, run the whole transaction again.

### Role and session variables

`WithRLS` runs a function in a transaction that has a role and session variables, for example for row-level security policies. Both end with the transaction:

```go
err := db.WithRLS(ctx, norm.RLSContext{
  Role:        "app_user",
  SessionVars: map[string]string{"app.tenant_id": "42"},
}, func(tx norm.Transaction) error {
  orders, err := norm.NewRepositoryWithExecutor[Order](db, tx.Exec()).Find(ctx)
  // only the rows of tenant 42
  return err
})
```

`SetRole`, `SetSessionVar` and their `Reset...` counterparts are deprecated: they change one random connection of the pool, and a later query of someone else may run with that role.
