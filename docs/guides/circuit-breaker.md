## Circuit Breaker

Enable in `Config` to protect against cascading failures.

```go
cfg.CircuitBreakerEnabled = true
cfg.CircuitFailureThreshold = 5
cfg.CircuitOpenTimeout = 30 * time.Second
cfg.CircuitHalfOpenMaxCalls = 1
```

Only errors that say the database is unreachable or unable to work count as failures: connection errors, timeouts, and the server's resource, shutdown and internal errors. A statement that the server rejects, such as a duplicate key, shows that it works. A call that its caller cancels counts neither way.

State changes are exposed to `Metrics.CircuitStateChanged`. Open-state attempts return a connection error mapped to `ORMError` with code `ErrCodeConnection`.
