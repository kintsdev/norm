## Observability & Logging

Logging and metrics are pluggable. Options:

```go
type corrID struct{} // context key

db, _ := norm.New(cfg,
    norm.WithLogger(norm.StdLogger{}),
    norm.WithLogMode(norm.LogInfo),
    norm.WithMetrics(norm.ExpvarMetrics{}),
    norm.WithLogContextFields(func(ctx context.Context) []norm.Field {
        if v := ctx.Value(corrID{}); v != nil { return []norm.Field{{Key: "corr_id", Value: v}} }
        return nil
    }),
    norm.WithSlowQueryThreshold(100*time.Millisecond),
    norm.WithLogParameterMasking(true),
)
```

Every statement is logged in the same way, whichever method runs it. `StdLogger` prints the statement with its arguments filled in and the other fields, such as `error` and `duration_ms`, in a trailing comment. `Debug()` on a builder logs its statement whatever the `LogMode` is.

`WithLogParameterMasking(true)` keeps arguments out of the log fields. An error is logged as the database returns it, and its text may quote a value.

Expose `expvar` metrics at `/debug/vars` using the example in `examples/observability/main.go`.
