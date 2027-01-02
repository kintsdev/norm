## Repository

Generic CRUD with soft delete, pagination, upsert, and bulk insert via CopyFrom.

`UpdatePartial`, `Upsert`, `CreateCopyFrom`, and struct-tag-driven CRUD APIs treat column names as identifiers. Keep those names static in application code; values should still come from placeholders or map values, not string-built SQL.

```go
type User struct { /* fields with db/norm tags */ }

repo := norm.NewRepository[User](db)
// Create
_ = repo.Create(ctx, &User{Email: "u@example.com", Username: "u", Password: "pw"})
// Batch
_ = repo.CreateBatch(ctx, []*User{{Email: "a@x", Username: "a", Password: "pw"}})
// Read
u, _ := repo.FindOne(ctx, norm.Eq("email", "u@example.com"))
// Update
if u != nil { _ = repo.Update(ctx, u) }
// Partial update
_ = repo.UpdatePartial(ctx, 1, map[string]any{"username": "u1"})
// Count/Exists
_, _ = repo.Count(ctx, norm.Eq("is_active", true))
_, _ = repo.Exists(ctx, norm.Eq("email", "u@example.com"))
// Pagination
page, _ := repo.FindPage(ctx, norm.PageRequest{Limit: 10, Offset: 0, OrderBy: "id ASC"})
_ = page
// Soft delete helpers
_ = repo.SoftDelete(ctx, 1)
_ = repo.Restore(ctx, 1)
_, _ = repo.SoftDeleteAll(ctx)
_, _ = repo.PurgeTrashed(ctx)
// Scopes
_, _ = repo.WithTrashed().FindOne(ctx, norm.Eq("id", 1))
_, _ = repo.OnlyTrashed().FindOne(ctx, norm.Eq("id", 1))
// Upsert
_ = repo.Upsert(ctx, &User{Email: "u@example.com", Username: "u2", Password: "pw"}, []string{"email"}, []string{"username"})
// Bulk insert
_, _ = repo.CreateCopyFrom(ctx, []*User{{Email: "b@x", Username: "b", Password: "pw"}}, "email", "username", "password")
```

The table is the one `AutoMigrate` creates: the result of the model's `TableName()` method, or else the plural of the struct name in snake case.

Methods that take an id compare it with the column tagged `primary_key`. With a composite key they use `id`; `Update` uses all key columns.

`UpdatePartial` sets `on_update:now()` columns and increments the `version` column, like `Update`.

`CreateBatch` inserts all entities or none. It runs every `BeforeCreate` hook before the first insert and every `AfterCreate` hook after the last one, still inside its transaction.

`Create` and `Upsert` leave zero-valued fields with a `default:` tag to the database. `Upsert` still writes such a field when you list its column in the conflict or update columns.
