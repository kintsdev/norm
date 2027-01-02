# norm vs GORM

Compares norm with GORM and hand-written pgx on the same tables, pool size and PostgreSQL server. This is a separate Go module, so GORM is not a dependency of norm.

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
| Get by ID | 21.1 | 22.0 | 27.3 | 27.2 | +24% | +24% |
| Get by ID, parallel | 6.4 | 7.2 | 13.7 | 13.3 | +90% | +84% |
| Find 100 rows | 73.9 | 80.8 | 212 | 215 | +163% | +166% |
| Find 1000 rows | 350 | 358 | 1368 | 1373 | +283% | +284% |
| Page of 25 + COUNT | 147.0 | 123.5 | 173.6 | 176.2 | +41% | +43% |
| Lazy load, 10 children | 23.4 | 25.3 | 34.3 | 34.5 | +36% | +37% |
| Eager load, 100 parents with 10 children each | 249 | 441 | 1076 | 1089 | +144% | +147% |
| Insert | 24.1 | 26.7 | 57.8 | 31.9 | +116% | +19% |
| Insert in a transaction | 48.0 | 51.5 | 57.6 | 57.8 | +12% | +12% |
| Update full row | 22.7 | 25.6 | 58.0 | 30.6 | +126% | +19% |
| Update one column | 21.8 | 23.6 | 52.9 | 26.2 | +124% | +11% |
| Upsert, existing row | 23.4 | 27.4 | 57.9 | 32.4 | +111% | +18% |
| Soft delete by ID | 28.2 | 28.9 | 58.7 | 32.3 | +103% | +12% |
| Delete by ID | 19.8 | 19.8 | 49.8 | 21.8 | +151% | +10% |

### Memory (KiB per operation, `B/op`)

| Operation | pgx | norm | gorm | gorm-tuned | gorm vs norm | gorm-tuned vs norm |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Get by ID | 1.3 | 2.7 | 6.9 | 6.9 | 2.5x | 2.5x |
| Get by ID, parallel | 1.3 | 2.7 | 6.9 | 6.9 | 2.5x | 2.5x |
| Find 100 rows | 41.4 | 42.5 | 91.8 | 91.9 | 2.2x | 2.2x |
| Find 1000 rows | 303 | 305 | 760 | 760 | 2.5x | 2.5x |
| Page of 25 + COUNT | 11.4 | 13.7 | 30.5 | 30.6 | 2.2x | 2.2x |
| Lazy load, 10 children | 2.3 | 3.5 | 8.1 | 8.1 | 2.3x | 2.4x |
| Eager load, 100 parents with 10 children each | 147 | 203 | 377 | 377 | 1.9x | 1.9x |
| Insert | 0.5 | 2.6 | 9.1 | 7.2 | 3.5x | 2.8x |
| Insert in a transaction | 1.1 | 3.2 | 10.7 | 10.4 | 3.3x | 3.2x |
| Update full row | 0.6 | 2.6 | 12.5 | 10.3 | 4.8x | 4.0x |
| Update one column | 0.4 | 1.7 | 8.5 | 5.5 | 5.0x | 3.2x |
| Upsert, existing row | 0.5 | 3.3 | 11.0 | 8.2 | 3.3x | 2.5x |
| Soft delete by ID | 0.4 | 0.7 | 8.0 | 5.0 | 11.4x | 7.1x |
| Delete by ID | 0.4 | 0.7 | 7.2 | 4.2 | 10.8x | 6.2x |

### Allocations (per operation, `allocs/op`)

| Operation | pgx | norm | gorm | gorm-tuned | gorm vs norm | gorm-tuned vs norm |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Get by ID | 22 | 42 | 112 | 114 | 2.7x | 2.7x |
| Get by ID, parallel | 22 | 42 | 112 | 114 | 2.7x | 2.7x |
| Find 100 rows | 326 | 338 | 1,904 | 1,906 | 5.6x | 5.6x |
| Find 1000 rows | 3,031 | 3,041 | 18,864 | 18,867 | 6.2x | 6.2x |
| Page of 25 + COUNT | 109 | 146 | 621 | 625 | 4.3x | 4.3x |
| Lazy load, 10 children | 30 | 44 | 163 | 165 | 3.7x | 3.8x |
| Eager load, 100 parents with 10 children each | 1,657 | 4,898 | 12,321 | 12,325 | 2.5x | 2.5x |
| Insert | 11 | 58 | 113 | 86 | 1.9x | 1.5x |
| Insert in a transaction | 23 | 72 | 120 | 123 | 1.7x | 1.7x |
| Update full row | 12 | 85 | 133 | 103 | 1.6x | 1.2x |
| Update one column | 11 | 56 | 102 | 71 | 1.8x | 1.3x |
| Upsert, existing row | 9 | 72 | 122 | 94 | 1.7x | 1.3x |
| Soft delete by ID | 7 | 16 | 100 | 69 | 6.2x | 4.3x |
| Delete by ID | 7 | 16 | 79 | 48 | 4.9x | 3.0x |

### Bulk insert, 500 rows

| Method | Time | Memory | Allocations |
| --- | ---: | ---: | ---: |
| norm `CreateCopyFrom` | 2.1 ms | 295 KiB | 4,570 |
| norm `CreateBatch` | 2.7 ms | 935 KiB | 9,420 |
| gorm `Create(&slice)` | 3.4 ms | 1,300 KiB | 13,043 |

Measured on 2027-01-02: Apple M3, PostgreSQL 18.2 in Docker (6 CPUs), client in the same container over a unix socket, Go 1.27.5, pgx 5.14.1, GORM 1.31.2. At least 16 rounds per benchmark.

## Reading the numbers

- There is almost no network latency here, so library overhead is at its most visible. Over a real network, round trips dominate: most single-query differences shrink, while default GORM writes get worse, because `BEGIN` and `COMMIT` add two round trips.
- `synchronous_commit=off` keeps disk flushes from hiding client cost. Absolute write times are higher with the PostgreSQL default.
- Memory and allocations are those of the Go client only, not of PostgreSQL. They barely change between runs, while times vary by several percent.
- The libraries do not do identical work:
  - norm and GORM return the generated ID of an insert or upsert, hand-written pgx does not.
  - norm's `Update` also checks the version column.
  - norm sends the COUNT and the SELECT of a page in one round trip, the other variants in two. That is most of its lead over hand-written pgx there.
  - For an eager load every variant runs two queries, one for the parents and one for all children. norm uses `EagerLoadMany`, GORM `Preload`.
  - `CreateCopyFrom` uses `COPY`, which cannot return generated IDs. `CreateBatch` and GORM's `Create` set them.

## Running

The benchmarks run `TRUNCATE` on `users`, `authors` and `posts`, so they use a separate `norm_bench` database. Point `BENCH_DSN` only at a throwaway one.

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
