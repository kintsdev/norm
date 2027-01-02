## Errors

Norm wraps failures into `ORMError` with a high-level `Code`, a human `Message`, and the original `Internal` error. SQL `Query` and `Args` are attached when available.

Error codes and typical sources:

- ErrCodeConnection: connection issues, circuit breaker open
- ErrCodeNotFound: no rows for `First`/`Last`, no row with the id in a repository method
- ErrCodeDuplicate: unique constraint violations (PG 23505)
- ErrCodeConstraint: FK/check/not-null/restrict/exclusion violations (PG 23503/23514/23502/23001/23P01)
- ErrCodeTransaction: serialization failures (PG 40001), context canceled, tx errors
- ErrCodeMigration: migration-specific errors
- ErrCodeValidation: bad inputs (wrong dest type, missing OrderBy for Last, etc.)
- ErrCodeInvalidColumn: unknown/undefined column (PG 42703 or API-level column checks)
- ErrCodeInvalidFunction: undefined function (PG 42883)
- ErrCodeInvalidCast: invalid text representation / cast issues (PG 22P02)
- ErrCodeStringTooLong: string data right truncation (PG 22001)

PostgreSQL mapping (subset):

- 23505 → ErrCodeDuplicate
- 23503/23514/23502/23001/23P01 → ErrCodeConstraint
- 40001 → ErrCodeTransaction

Special cases:

- Circuit breaker open → ErrCodeConnection
- Context canceled → ErrCodeTransaction

Pattern: handling by code

```go
if err != nil {
  var oe *norm.ORMError
  if errors.As(err, &oe) {
    switch oe.Code {
    case norm.ErrCodeNotFound:
      // 404-like path
    case norm.ErrCodeDuplicate:
      // return 409
    case norm.ErrCodeConstraint:
      // 422 validation
    case norm.ErrCodeInvalidColumn:
      // 400-level invalid field/column
    case norm.ErrCodeInvalidFunction:
      // 400-level invalid function
    case norm.ErrCodeInvalidCast:
      // 400-level invalid cast/parse
    case norm.ErrCodeStringTooLong:
      // 400-level payload too long for column
    case norm.ErrCodeConnection:
      // 503 retryable
    }
  }
}
```

Inspecting the original pg error:

```go
var pgErr *pgconn.PgError
if errors.As(err, &pgErr) {
  // pgErr.Code, pgErr.Detail, pgErr.ConstraintName
}
```

NotFound behavior:

- `QueryBuilder.First/Last` returns `ErrCodeNotFound` when no rows.
- Repository `GetByID/FindOne` returns `ErrCodeNotFound` when not found.
- Repository `Update`, `UpdatePartial`, `Delete`, `SoftDelete` and `Restore` return `ErrCodeNotFound` when no row has the id, and then skip their `After...` hook. `Update` of a model with a `version` column returns `ErrCodeTransaction` instead, because it cannot tell a missing row from a changed one.
- Methods for many rows, such as `SoftDeleteAll`, `PurgeTrashed` and the builder's `Delete` and `ExecUpdate`, return the number of rows, which may be 0.

Validation errors examples:

- `Last` without `OrderBy`
- `Delete` or `ExecUpdate` without a condition or `AllRows`
- `Exec` called without prior `Raw`
- Wrong dest type for `Find` (expecting a pointer to a slice of structs or maps) or for `ExecInsert/ExecUpdate` with RETURNING (expecting `*[]map[string]any`); reported before the statement runs

Observability:

- When logging is enabled, fields include `sql`, `args`, and `stmt` (inlined SQL). Use `WithLogParameterMasking(true)` to hide args and avoid inlining.
