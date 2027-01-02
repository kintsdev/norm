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

`WithTransaction` rolls back when the function returns an error or panics. An error of the commit itself, such as a deferred constraint, is returned as an `ORMError`.

Statements in a transaction are never retried one by one, see [Retries](retries.md). To retry, run the whole transaction again.
