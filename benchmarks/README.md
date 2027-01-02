# norm vs GORM

Compares norm with GORM and hand-written pgx on the same table, pool size and PostgreSQL server. This is a separate Go module, so GORM is not a dependency of norm.

| Variant | What it is |
| --- | --- |
| `pgx` | Hand-written SQL and `Scan`: the floor for an ORM on pgx |
| `norm` | norm with default settings |
| `gorm` | GORM with default settings (every write runs in its own transaction) |
| `gorm-tuned` | GORM with `SkipDefaultTransaction` and `PrepareStmt` |

## Results

Medians; lower is better everywhere. The last two columns compare GORM with norm.

### Time (µs per operation)

| Operation | pgx | norm | gorm | gorm-tuned | gorm vs norm | gorm-tuned vs norm |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Get by ID | 20.1 | 21.7 | 27.5 | 27.9 | +27% | +29% |
| Get by ID, parallel | 6.4 | 7.1 | 13.8 | 13.4 | +94% | +89% |
| Find 100 rows | 75.2 | 83.5 | 217 | 220 | +160% | +163% |
| Find 1000 rows | 355 | 359 | 1388 | 1385 | +286% | +286% |
| Page of 25 + COUNT | 146.1 | 123.5 | 176.1 | 177.1 | +43% | +43% |
| Insert | 24.1 | 27.3 | 57.6 | 32.3 | +111% | +19% |
| Insert in a transaction | 49.7 | 52.5 | 58.6 | 57.7 | +12% | +10% |
| Update full row | 23.0 | 26.4 | 59.0 | 31.2 | +123% | +18% |
| Update one column | 21.9 | 23.9 | 53.0 | 26.7 | +122% | +12% |
| Upsert, existing row | 23.7 | 27.6 | 58.4 | 32.9 | +111% | +19% |

### Memory (KiB per operation, `B/op`)

| Operation | pgx | norm | gorm | gorm-tuned | gorm vs norm | gorm-tuned vs norm |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Get by ID | 1.3 | 2.7 | 6.9 | 6.9 | 2.6x | 2.6x |
| Get by ID, parallel | 1.3 | 2.7 | 6.9 | 6.9 | 2.6x | 2.6x |
| Find 100 rows | 41.4 | 42.5 | 91.8 | 91.9 | 2.2x | 2.2x |
| Find 1000 rows | 303 | 305 | 760 | 760 | 2.5x | 2.5x |
| Page of 25 + COUNT | 11.4 | 13.7 | 30.5 | 30.6 | 2.2x | 2.2x |
| Insert | 0.5 | 2.6 | 9.1 | 7.2 | 3.6x | 2.8x |
| Insert in a transaction | 1.1 | 3.2 | 10.7 | 10.4 | 3.3x | 3.3x |
| Update full row | 0.6 | 2.2 | 12.5 | 10.3 | 5.6x | 4.6x |
| Update one column | 0.4 | 1.6 | 8.5 | 5.5 | 5.5x | 3.5x |
| Upsert, existing row | 0.5 | 3.3 | 11.0 | 8.2 | 3.3x | 2.5x |

### Allocations (per operation, `allocs/op`)

| Operation | pgx | norm | gorm | gorm-tuned | gorm vs norm | gorm-tuned vs norm |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Get by ID | 22 | 39 | 112 | 114 | 2.9x | 2.9x |
| Get by ID, parallel | 22 | 39 | 112 | 114 | 2.9x | 2.9x |
| Find 100 rows | 326 | 338 | 1,904 | 1,906 | 5.6x | 5.6x |
| Find 1000 rows | 3,031 | 3,041 | 18,865 | 18,866 | 6.2x | 6.2x |
| Page of 25 + COUNT | 109 | 146 | 621 | 625 | 4.3x | 4.3x |
| Insert | 11 | 56 | 113 | 86 | 2.0x | 1.5x |
| Insert in a transaction | 23 | 70 | 120 | 123 | 1.7x | 1.8x |
| Update full row | 12 | 82 | 133 | 103 | 1.6x | 1.3x |
| Update one column | 11 | 52 | 102 | 71 | 2.0x | 1.4x |
| Upsert, existing row | 9 | 70 | 122 | 94 | 1.7x | 1.3x |

### Bulk insert, 500 rows

| Method | Time | Memory | Allocations |
| --- | ---: | ---: | ---: |
| norm `CreateCopyFrom` | 2.1 ms | 283 KiB | 4,568 |
| norm `CreateBatch` | 2.7 ms | 926 KiB | 8,421 |
| gorm `Create(&slice)` | 3.4 ms | 1,300 KiB | 13,042 |

Measured on 2027-01-02: Apple M3, PostgreSQL 18.2 in Docker (6 CPUs), client in the same container over a unix socket, Go 1.27.5, pgx 5.14.1, GORM 1.31.2. At least 16 rounds per benchmark.

## Reading the numbers

- There is almost no network latency here, so library overhead is at its most visible. Over a real network, round trips dominate: most single-query differences shrink, while default GORM writes get worse, because `BEGIN` and `COMMIT` add two round trips.
- `synchronous_commit=off` keeps disk flushes from hiding client cost. Absolute write times are higher with the PostgreSQL default.
- Memory and allocations are those of the Go client only, not of PostgreSQL. They barely change between runs, while times vary by several percent.
- The libraries do not do identical work:
  - norm and GORM return the generated ID of an insert or upsert, hand-written pgx does not.
  - norm's `Update` also checks the version column.
  - norm sends the COUNT and the SELECT of a page in one round trip, the other variants in two. That is most of its lead over hand-written pgx there.
  - `CreateCopyFrom` uses `COPY`, which cannot return generated IDs. `CreateBatch` and GORM's `Create` set them.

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
