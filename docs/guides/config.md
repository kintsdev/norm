## Configuration

Construct `norm.Config` or use a connection string.

```go
cfg := &norm.Config{
  Host: "localhost",
  Port: 5432,
  Database: "postgres",
  Username: "postgres",
  Password: "postgres",
  SSLMode: "disable",
  MaxConnections: 10,
  MinConnections: 1,
  MaxConnLifetime: 30 * time.Minute,
  MaxConnIdleTime: 5 * time.Minute,
  HealthCheckPeriod: 30 * time.Second,
  ConnectTimeout: 5 * time.Second,
  ApplicationName: "myapp",
  ReadOnlyConnString: "host=replica dbname=postgres user=postgres password=postgres sslmode=disable",
  RetryAttempts: 3,
  RetryBackoff: 100 * time.Millisecond,
  StatementCacheCapacity: 256,
  // Circuit breaker
  CircuitBreakerEnabled: true,
  CircuitFailureThreshold: 5,
  CircuitOpenTimeout: 30 * time.Second,
  CircuitHalfOpenMaxCalls: 1,
}
db, err := norm.New(cfg)
```

Values may contain spaces and quotes. A field that is left empty falls back to what pgx uses by default, for example `PGPASSWORD` for an empty `Password`. `ConnectTimeout` is rounded up to whole seconds.

An empty `SSLMode` falls back to `PGSSLMODE`, or else to `prefer`: the connection is encrypted if the server offers it, but the server is not verified. Set `verify-full` when the database is not on the same machine, and `disable` to skip the attempt.

Alternatively:

```go
db, err := norm.NewWithConnString("host=... port=... dbname=... user=... password=... sslmode=disable")
```

`ReadOnlyConnString` enables a read-replica pool. Reads are routed automatically; force with `QueryRead()` or `UseReadPool()` and override with `UsePrimary()`.
