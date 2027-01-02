## Cache Interface

Plug in your own cache by implementing `Cache`.

```go
type Cache interface {
  Get(ctx context.Context, key string) ([]byte, bool, error)
  Set(ctx context.Context, key string, value []byte, ttl time.Duration) error
  Invalidate(ctx context.Context, keys ...string) error
}
```

Usage in builder:

```go
// Read-through
_ = db.Query().Table("users").WithCacheKey("users:first", 10*time.Second).Limit(1).Find(ctx, &rows)
// Invalidate after writes
_, _ = db.Query().Table("users").Set("username = ?", "u2").Where("id = ?", 1).WithInvalidateKeys("users:first").ExecUpdate(ctx, nil)
```

Notes:

- Caching targets `[]map[string]any`. Cached rows pass through JSON: integers come back as `int64` and other numbers as `float64`, but a value that JSON has no type for, such as a time, comes back as a string.
- In a transaction, reads skip the cache and keys are invalidated after the commit, so that rows of a transaction that rolls back are never served.
