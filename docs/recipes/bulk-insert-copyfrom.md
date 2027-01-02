## Bulk Insert (CopyFrom)

High-throughput bulk insert using pgx `CopyFrom` via repository.

```go
count, err := repo.CreateCopyFrom(ctx,
  []*User{{Email: "b1@example.com", Username: "b1", Password: "pw"}, {Email: "b2@example.com", Username: "b2", Password: "pw"}},
  "email", "username", "password", "is_active",
)
```

Notes:

- The entities do not get the IDs of their rows. `CreateBatch` sets them, but is slower.
- On a repository bound to a transaction (`tx.Exec()`), the rows are copied within that transaction.
