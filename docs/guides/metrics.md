## Metrics

Provide your own collector by implementing `Metrics` or use `ExpvarMetrics` as a simple example.

```go
type Metrics interface {
  QueryDuration(duration time.Duration, query string)
  ConnectionCount(active, idle int32)
  ErrorCount(errorType string)
  CircuitStateChanged(state string)
}

// Wire it in
db, _ := norm.New(cfg, norm.WithMetrics(MyMetrics{}))
```

- `QueryDuration` is called for every statement, whichever method runs it.
- `ErrorCount` is called for every statement that fails, with one of `connection`, `duplicate`, `constraint`, `transaction`, `validation`, `invalid_column`, `invalid_function`, `invalid_cast`, `string_too_long` and `other`.
- `ConnectionCount` is deprecated and never called. Read `db.Pool().Stat()` instead.

Example adapter (`ExpvarMetrics`) exposes counters under `/debug/vars` when the expvar handler is mounted.


