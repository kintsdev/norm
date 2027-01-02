## Retries

Configure transient error retries via `Config`.

```go
cfg.RetryAttempts = 3
cfg.RetryBackoff = 100 * time.Millisecond
db, _ := norm.New(cfg)
```

Notes:

- Retries apply to database operations performed through the client.
- Only errors that another attempt may cure are retried: connection errors, timeouts, serialization failures, deadlocks and unavailable locks. Others, such as a duplicate key, are returned at once.
- A statement in a transaction is not retried, because Postgres refuses further statements after an error. Run the whole transaction again instead.
- Ensure idempotency for writes that may be retried.
