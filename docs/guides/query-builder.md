## Query Builder

`QueryBuilder` is mutable and not goroutine-safe. Build a fresh chain per query instead of reusing the same builder across concurrent goroutines.

`Table`, `Join`, `OrderBy`, `Set`, and `Raw` accept SQL fragments. Do not pass untrusted user input to these methods. Use placeholders for values, and prefer `TableQ` / `SelectQ` / `SelectQI` when you need identifier quoting.

Select:

```go
var rows []map[string]any
_ = db.Query().Table("users").Select("id", "email").Where("is_active = ?", true).OrderBy("id ASC").Limit(10).Find(ctx, &rows)
```

Named params and IN:

```go
_ = db.Query().Table("users").WhereNamed("id IN :ids", map[string]any{"ids": []int64{1,2,3}}).Find(ctx, &rows)
```

`Where` and `WhereNamed` can be combined in any order. Each call is one condition: a call that contains `OR` gets its own parentheses, so it cannot widen the others.

`?` placeholders are found outside quotes and comments only. Write `??` for a literal `?`, such as the JSONB operator, and cast a parameter yourself where Postgres cannot tell its type:

```go
_ = db.Query().Raw("SELECT * FROM docs WHERE data ?? ? AND owner = ?::uuid", "title", ownerID).Find(ctx, &rows)
```

More `?` than arguments is an error.

Results:

- `Find` fills a `*[]T`, `*[]*T` or `*[]map[string]any`. Columns without a matching field are skipped, and a NULL leaves a non-pointer field at its zero value.
- A value that does not fit its field, such as `10.5` into an `int64`, is an error that names the column.
- `First` and `Last` return `ErrCodeNotFound` when there is no row, whatever the destination is. `Last` reverses every column of the `OrderBy`.

Conditions DSL:

```go
_ = db.Query().Table("users").WhereCond(norm.And(norm.Eq("is_active", true), norm.Ne("email", "x@example.com"))).Find(ctx, &rows)
```

Insert/Update/Delete with RETURNING:

```go
var inserted []map[string]any
_, _ = db.Query().Table("profiles").Insert("user_id", "bio").Values(1, "hello").Returning("id").ExecInsert(ctx, &inserted)

var updated []map[string]any
_, _ = db.Query().Table("users").Set("username = ?", "u2").Where("email = ?", "u@example.com").Returning("id").ExecUpdate(ctx, &updated)

_, _ = db.Query().Table("profiles").Where("user_id = ?", 1).HardDelete().Delete(ctx)
```

`Delete` and `ExecUpdate` without a condition return an error, because a forgotten `Where` would change the whole table. Say so if you mean it:

```go
_, _ = db.Query().Table("sessions").AllRows().HardDelete().Delete(ctx)
```

Keyset pagination helpers:

```go
_ = db.Query().Table("users").OrderBy("id ASC").After("id", 123).Limit(20).Find(ctx, &rows)
```

`After` and `Before` follow the direction that `OrderBy` gives their column. `After` / `Before`, `Insert`, `Returning`, and `OnConflict` are intended for column identifiers and are quoted automatically.

Read routing:

```go
_ = db.QueryRead().Table("users").Limit(1).Find(ctx, &rows)
_ = db.Query().UseReadPool().Table("users").Limit(1).Find(ctx, &rows)
_ = db.Query().UsePrimary().Table("users").Limit(1).Find(ctx, &rows)
```

On a builder of a transaction (`tx.Query()`), `UsePrimary` and `UseReadPool` change nothing: the query stays in the transaction.

Soft delete scoping for `Model(...)` queries (auto `deleted_at IS NULL`):

```go
// When using Model(&User{}), a default soft-delete filter is applied if the model has a deleted_at column.
_ = db.Query().Model(&User{}).Find(ctx, &rows)               // default excludes deleted
_ = db.Query().Model(&User{}).WithTrashed().Find(ctx, &rows) // include deleted
_ = db.Query().Model(&User{}).OnlyTrashed().Find(ctx, &rows) // only deleted
```

Identifier quoting helpers:

```go
_ = db.Query().TableQ("public.users").SelectQ("users.id", "users.email").Find(ctx, &rows)
_ = db.Query().SelectQI("strange.name").Find(ctx, &rows)
```
