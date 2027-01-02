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
| Get by ID | 21.2 | 21.4 | 27.2 | 27.2 | +27% | +27% |
| Get by ID, parallel | 6.5 | 6.9 | 13.8 | 13.2 | +100% | +92% |
| Find 100 rows | 74.0 | 72.7 | 213 | 214 | +193% | +195% |
| Find 1000 rows | 351 | 332 | 1377 | 1356 | +315% | +309% |
| Page of 25 + COUNT | 145.1 | 121.8 | 174.6 | 173.0 | +43% | +42% |
| Lazy load, 10 children | 24.3 | 25.9 | 35.4 | 35.0 | +36% | +35% |
| Eager load, 100 parents with 10 children each | 261 | 286 | 1107 | 1084 | +288% | +279% |
| Insert | 23.6 | 26.3 | 56.6 | 32.0 | +115% | +22% |
| Insert in a transaction | 48.7 | 51.1 | 57.7 | 57.5 | +13% | +13% |
| Update full row | 22.6 | 23.5 | 58.2 | 30.6 | +147% | +30% |
| Update one column | 21.5 | 22.6 | 53.2 | 26.2 | +135% | +16% |
| Upsert, existing row | 23.3 | 26.2 | 57.8 | 32.6 | +120% | +24% |
| Soft delete by ID | 29.2 | 29.5 | 60.4 | 33.3 | +105% | +13% |
| Delete by ID | 19.3 | 19.3 | 49.5 | 22.5 | +157% | +17% |

### Memory (KiB per operation, `B/op`)

| Operation | pgx | norm | gorm | gorm-tuned | gorm vs norm | gorm-tuned vs norm |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Get by ID | 1.3 | 2.0 | 6.9 | 6.9 | 3.4x | 3.4x |
| Get by ID, parallel | 1.3 | 2.0 | 6.9 | 6.9 | 3.4x | 3.4x |
| Find 100 rows | 41.4 | 17.8 | 91.8 | 91.9 | 5.1x | 5.1x |
| Find 1000 rows | 303 | 158 | 760 | 760 | 4.8x | 4.8x |
| Page of 25 + COUNT | 11.4 | 8.2 | 30.5 | 30.6 | 3.7x | 3.8x |
| Lazy load, 10 children | 2.3 | 3.6 | 8.1 | 8.1 | 2.2x | 2.2x |
| Eager load, 100 parents with 10 children each | 147 | 105 | 377 | 377 | 3.6x | 3.6x |
| Insert | 0.5 | 1.6 | 9.1 | 7.2 | 5.6x | 4.4x |
| Insert in a transaction | 1.1 | 2.3 | 10.7 | 10.4 | 4.7x | 4.6x |
| Update full row | 0.6 | 0.9 | 12.5 | 10.3 | 13.5x | 11.2x |
| Update one column | 0.4 | 1.0 | 8.5 | 5.5 | 8.8x | 5.7x |
| Upsert, existing row | 0.5 | 2.1 | 11.0 | 8.2 | 5.2x | 3.9x |
| Soft delete by ID | 0.4 | 0.5 | 8.0 | 5.0 | 17.1x | 10.7x |
| Delete by ID | 0.4 | 0.5 | 7.2 | 4.2 | 15.8x | 9.1x |

### Allocations (per operation, `allocs/op`)

| Operation | pgx | norm | gorm | gorm-tuned | gorm vs norm | gorm-tuned vs norm |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Get by ID | 22 | 24 | 112 | 114 | 4.7x | 4.8x |
| Get by ID, parallel | 22 | 24 | 112 | 114 | 4.7x | 4.8x |
| Find 100 rows | 326 | 34 | 1,904 | 1,906 | 56.0x | 56.1x |
| Find 1000 rows | 3,031 | 47 | 18,864 | 18,866 | 401.4x | 401.4x |
| Page of 25 + COUNT | 109 | 63 | 621 | 625 | 9.9x | 9.9x |
| Lazy load, 10 children | 30 | 31 | 163 | 165 | 5.3x | 5.3x |
| Eager load, 100 parents with 10 children each | 1,657 | 182 | 12,321 | 12,324 | 67.7x | 67.7x |
| Insert | 11 | 23 | 113 | 86 | 4.9x | 3.7x |
| Insert in a transaction | 23 | 37 | 120 | 123 | 3.2x | 3.3x |
| Update full row | 12 | 13 | 133 | 103 | 10.2x | 7.9x |
| Update one column | 11 | 15 | 102 | 71 | 6.8x | 4.7x |
| Upsert, existing row | 9 | 25 | 122 | 94 | 4.9x | 3.8x |
| Soft delete by ID | 7 | 8 | 100 | 69 | 12.5x | 8.6x |
| Delete by ID | 7 | 8 | 79 | 48 | 9.9x | 6.0x |

### Bulk insert, 500 rows

| Method | Time | Memory | Allocations |
| --- | ---: | ---: | ---: |
| norm `CreateCopyFrom` | 2.0 ms | 236 KiB | 3,066 |
| norm `CreateBatch` | 2.6 ms | 569 KiB | 3,219 |
| gorm `Create(&slice)` | 3.4 ms | 1,299 KiB | 13,042 |

Measured on 2027-01-02: Apple M3, PostgreSQL 18.2 in Docker (6 CPUs), client in the same container over a unix socket, Go 1.27.5, pgx 5.14.1, GORM 1.31.2. At least 16 rounds per benchmark.

## 10 million rows

The same libraries on a `users` table of 10 million rows with five indexes, which fits into the cache of PostgreSQL. Operations by id use random ids.

| Operation | pgx | norm | gorm | gorm-tuned |
| --- | ---: | ---: | ---: | ---: |
| Get by ID | 23.4 µs | 23.9 µs | 31.0 µs | 30.9 µs |
| 100 rows after an id (`After`) | 92.7 µs | 72.9 µs | 243 µs | 241 µs |
| Page of 25 + COUNT | 158 ms | 164 ms | 168 ms | 173 ms |
| Insert | 26.6 µs | 28.6 µs | 59.8 µs | 34.2 µs |
| Update one column | 29.1 µs | 28.6 µs | 59.8 µs | 32.9 µs |
| Find 1 million rows at once | 392 ms | 270 ms | 1.2 s | 1.2 s |
| Read all 10 million, 10,000 per query | 3.8 s | 2.7 s | 13.3 s | 13.2 s |

| Allocations and memory | pgx | norm | gorm | gorm-tuned |
| --- | ---: | ---: | ---: | ---: |
| 100 rows after an id (`After`) | 327, 42.9 KiB | 40, 18.9 KiB | 2,005, 95.0 KiB | 2,007, 95.0 KiB |
| Find 1 million rows at once | 3.0 M, 761 MiB | 23,621, 161 MiB | 19.0 M, 1.3 GiB | 19.0 M, 1.3 GiB |
| Read all 10 million, 10,000 per query | 30.0 M, 5.2 GiB | 294,256, 1.6 GiB | 190.2 M, 10.2 GiB | 190.2 M, 10.2 GiB |

| Write 10 million posts, 10,000 per call | Time | Rows per second | Memory | Allocations |
| --- | ---: | ---: | ---: | ---: |
| pgx `CopyFrom` | 12.4 s | 809,598 | 1.3 GiB | 30.1 M |
| norm `CreateCopyFrom` | 12.1 s | 826,782 | 1.2 GiB | 20.1 M |
| norm `CreateBatch` | 18.9 s | 529,600 | 5.2 GiB | 21.8 M |
| gorm `CreateInBatches(1000)` | 26.5 s | 377,952 | 8.7 GiB | 100.1 M |

- Single-row operations take about as long as with 1,000 rows, because an index finds the row in both cases.
- A page with a COUNT takes as long as PostgreSQL needs to count 10 million rows, whatever the library. Keyset pagination with `After` does not count, and is about 2,000 times faster here.
- Memory is the sum of all allocations. Reading in pages needs only one page at a time.
- Posts have three indexes, and maintaining them is most of the work: without them PostgreSQL takes 2.5 s for the same `COPY`. Only `CreateBatch` and `CreateInBatches` set the generated IDs.

Medians of 12 rounds for the update, 6 for the other fast operations, 4 for the page and the million rows, and 3 for reading and writing everything.

## Reading the numbers

- There is almost no network latency here, so library overhead is at its most visible. Over a real network, round trips dominate: most single-query differences shrink, while default GORM writes get worse, because `BEGIN` and `COMMIT` add two round trips.
- `synchronous_commit=off` keeps disk flushes from hiding client cost. Absolute write times are higher with the PostgreSQL default.
- Memory and allocations are those of the Go client only, not of PostgreSQL. They barely change between runs, while times vary by several percent.
- The libraries do not do identical work:
  - norm and GORM return the generated ID of an insert or upsert, hand-written pgx does not.
  - norm's `Update` also checks the version column.
  - norm sends the COUNT and the SELECT of a page in one round trip, the other variants in two. That is most of its lead over hand-written pgx there.
  - For an eager load every variant runs two queries, one for the parents and one for all children. norm uses `EagerLoadMany`, GORM `Preload`.
  - norm allocates less than hand-written pgx for many rows, because `Scan` allocates every text on its own. In norm the short texts of neighbouring rows share blocks of up to 1 KiB, so a program that keeps one of them keeps its block.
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

The benchmarks with 10 million rows only run with `BENCH_LARGE_ROWS`. The first one fills the table, which takes over a minute, and the others reuse it. They need about 6 GB of disk, and the results above a PostgreSQL with `shared_buffers=4GB`, `max_wal_size=6GB`, `checkpoint_timeout=1h` and `autovacuum=off`:

```bash
docker exec -e BENCH_LARGE_ROWS=10000000 -e BENCH_DSN="host=/var/run/postgresql user=postgres password=postgres dbname=norm_bench sslmode=disable synchronous_commit=off" \
  kints-pg /tmp/norm-bench -test.run='^$' -test.bench=Large -test.benchtime=1x -test.timeout=30m
```

On Linux with a local PostgreSQL, create `norm_bench` and run `go test -run='^$' -bench=. -count=8`.
