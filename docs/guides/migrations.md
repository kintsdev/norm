## Migrations

Two ways to manage schema:

- Programmatic: `kn.AutoMigrate(models...)` and `AutoMigrateWithOptions` for controlled drops.
- File-based: `MigrateUpDir`/`MigrateDownDir` for `*.up.sql`/`*.down.sql` files.

Programmatic example:

```go
// Given models with `db` and `norm` tags
if err := db.AutoMigrate(&User{}, &Profile{}); err != nil { /* handle */ }

// Allow drops (careful):
if err := db.AutoMigrateWithOptions(ctx, migration.ApplyOptions{AllowDropColumns: true}, &User{}); err != nil { /* handle */ }
```

`AutoMigrate` takes no context; use `AutoMigrateWithOptions` with empty options to pass one.

`AutoMigrate` plans and applies under a lock, so several instances may start at the same time. It only creates, adds and renames. Each option allows one kind of drop, and only for what the models do not declare:

- `AllowDropColumns`: columns of model tables.
- `AllowDropIndexes`: indexes of model tables whose name starts with `idx_`. An index that changes between unique and not unique is recreated, too.
- `AllowDropConstraints`: foreign keys of model tables whose name starts with `fk_`.
- `AllowDropTables`: every table in the `public` schema without a model, except `schema_migrations`.

File-based example:

```go
// ./migrations/0001_init.up.sql, 0001_init.down.sql
if err := db.MigrateUpDir(ctx, "./migrations"); err != nil { /* handle */ }
// Roll back last N
if err := db.MigrateDownDir(ctx, "./migrations", 1); err != nil { /* handle */ }

// Safety gates for manual down migrations
db.SetManualMigrationOptions(migration.ManualOptions{AllowTableDrop: false, AllowColumnDrop: false})
```

A file is sent to the server as it is, so function bodies and quoted semicolons are fine. All pending files run in one transaction: a statement that fails undoes them all. Two files with the same version and direction are an error.

Both ways record what they applied in `schema_migrations`: files and Go migrations under their own version, `AutoMigrate` under -1, -2 and so on. A file and a Go migration must not have the same version. An applied file must not change: `MigrateUpDir` compares it with the recorded checksum and returns an error if it differs. Line endings do not count. Write a new file instead. If the change is harmless, such as a comment, clear the checksum:

```sql
UPDATE schema_migrations SET checksum = NULL WHERE version = 1;
```

Earlier releases numbered `AutoMigrate` from 1 upwards, so a file with the same version fails with this error, too. Free the version, and the file is applied:

```sql
UPDATE schema_migrations
SET version = (SELECT LEAST(MIN(version), 0) - 1 FROM schema_migrations)
WHERE version = 1;
```

The safety gate refuses a down file that drops a table or column, with or without the word `COLUMN`, also inside a `DO` block. It guards against accidents; it does not look into functions that the file calls, and `DROP SCHEMA ... CASCADE` passes.

Preview a plan:

```go
mig := migration.NewMigrator(db.Pool())
plan, err := mig.Plan(ctx, &User{}, &Profile{})
fmt.Print(migration.FormatPlan(plan))
```
