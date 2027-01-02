## Optimistic Locking

Use `norm:"version"` to auto-increment version on update and detect write conflicts.

```go
type User struct {
  ID      int64 `db:"id" norm:"primary_key,auto_increment"`
  Version int64 `db:"version" norm:"version"`
}

// First read user into u1 and u2, update both; second update will fail with conflict
_ = repo.Update(ctx, u1)
if err := repo.Update(ctx, u2); err != nil { /* conflict */ }
```

`UpdatePartial` increments the version as well, so an `Update` of an entity read before it is a conflict, too.

A successful `Update` also increments the version of the entity in memory, before `AfterUpdate` runs, so you can change and update it again. Do not increment it yourself: the next `Update` would be a conflict. Read the entity again after a conflict, after an `UpdatePartial`, and when the transaction of the `Update` was rolled back: then its version is not the one in the database.
