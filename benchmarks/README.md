# norm vs GORM

Compares norm with GORM and hand-written pgx on the same table, pool size and PostgreSQL server. This is a separate Go module, so GORM is not a dependency of norm.

| Variant | What it is |
| --- | --- |
| `pgx` | Hand-written SQL and `Scan`: the floor for an ORM on pgx |
| `norm` | norm with default settings |
| `gorm` | GORM with default settings (every write runs in its own transaction) |
| `gorm-tuned` | GORM with `SkipDefaultTransaction` and `PrepareStmt` |

## Results

Median time per operation in µs; lower is better. The last two columns are relative to norm.

| Operation | pgx | norm | gorm | gorm-tuned | gorm | gorm-tuned |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Get by ID | 20.2 | 22.1 | 27.1 | 27.7 | +23% | +26% |
| Get by ID, parallel | 6.3 | 7.7 | 14.3 | 13.9 | +86% | +81% |
| Find 100 rows | 73.0 | 81.9 | 217.8 | 220.6 | +166% | +169% |
| Find 1000 rows | 354 | 365 | 1416 | 1406 | +288% | +286% |
| Page of 25 + COUNT | 145.6 | 139.1 | 174.3 | 176.2 | +25% | +27% |
| Insert | 23.5 | 25.1 | 57.7 | 31.6 | +130% | +26% |
| Insert in a transaction | 47.6 | 49.7 | 57.7 | 58.0 | +16% | +17% |
| Update full row | 22.7 | 26.3 | 57.7 | 31.3 | +120% | +19% |
| Update one column | 21.6 | 23.8 | 52.9 | 26.6 | +123% | +12% |
| Upsert, existing row | 24.0 | 25.6 | 57.9 | 33.7 | +127% | +32% |

| Bulk insert, 500 rows | Time | Memory | Allocations |
| --- | ---: | ---: | ---: |
| norm `CreateCopyFrom` | 2.1 ms | 285 KiB | 4,573 |
| gorm `Create(&slice)` | 3.5 ms | 1,301 KiB | 13,043 |
| norm `CreateBatch` | 4.1 ms | 1,056 KiB | 18,550 |

Memory and allocations per operation:

| Operation | norm | gorm | gorm-tuned |
| --- | ---: | ---: | ---: |
| Get by ID | 3.1 KiB / 53 | 6.9 KiB / 112 | 6.9 KiB / 114 |
| Find 1000 rows | 305 KiB / 3,054 | 760 KiB / 18,864 | 760 KiB / 18,866 |
| Insert | 1.7 KiB / 41 | 9.1 KiB / 113 | 7.2 KiB / 86 |
| Update full row | 2.5 KiB / 99 | 12.5 KiB / 133 | 10.3 KiB / 103 |

Measured on 2027-01-02: Apple M3, PostgreSQL 18.2 in Docker (6 CPUs), client in the same container over a unix socket, Go 1.27.5, pgx 5.14.1, GORM 1.31.2. 16 rounds per benchmark, 8 for the pgx reads.

## Reading the numbers

- There is almost no network latency here, so library overhead is at its most visible. Over a real network, round trips dominate: most single-query differences shrink, while default GORM writes get worse, because `BEGIN` and `COMMIT` add two round trips.
- `synchronous_commit=off` keeps disk flushes from hiding client cost. Absolute write times are higher with the PostgreSQL default.
- The libraries do not do identical work. GORM's `Create` returns the generated ID and norm's does not; norm's `Update` also checks the version column. For pages, norm writes `LIMIT` and `OFFSET` into the SQL while the other variants bind them as parameters, which may be why it beats hand-written pgx there.

## Running

The benchmarks run `TRUNCATE users`, so they use a separate `norm_bench` database. Point `BENCH_DSN` only at a throwaway one.

On macOS, run the client inside the database container. Docker Desktop's port forwarding added about 15 ms to every 100-row read, which hides any difference between libraries.

```bash
make db-up
docker exec kints-pg createdb -U postgres norm_bench
cd benchmarks
GOOS=linux GOARCH=$(go env GOARCH) CGO_ENABLED=0 go test -c -o /tmp/norm-bench .
docker cp /tmp/norm-bench kints-pg:/tmp/norm-bench
docker exec -e BENCH_DSN="host=/var/run/postgresql user=postgres password=postgres dbname=norm_bench sslmode=disable synchronous_commit=off" \
  kints-pg /tmp/norm-bench -test.run='^$' -test.bench=. -test.benchtime=150ms -test.count=8
```

On Linux with a local PostgreSQL, create `norm_bench` and run `go test -run='^$' -bench=. -count=8`.
