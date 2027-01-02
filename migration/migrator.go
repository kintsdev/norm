package migration

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Migrator handles migrations and schema management
type Migrator struct {
	pool *pgxpool.Pool
	// manual migration safety options
	manualOpts ManualOptions
}

func NewMigrator(pool *pgxpool.Pool) *Migrator { return &Migrator{pool: pool} }

// ManualOptions controls safety gates for manual file-based migrations
type ManualOptions struct {
	AllowTableDrop  bool // allow DROP TABLE in down migrations
	AllowColumnDrop bool // allow ALTER TABLE ... DROP COLUMN in down migrations
}

// SetManualOptions sets safety options for manual migrations
func (m *Migrator) SetManualOptions(opts ManualOptions) { m.manualOpts = opts }

// PlanResult is a preview of migration operations
type PlanResult struct {
	Statements            []string
	UnsafeStatements      []string
	Warnings              []string
	DestructiveStatements []string
	IndexDrops            []string
	ConstraintDrops       []string
	TableDrops            []string // tables in DB but not in models (explicit opt-in to apply)
	TableRenames          []string // table rename statements detected via model tag
}

const createMigrationsTable = `CREATE TABLE IF NOT EXISTS schema_migrations (version BIGINT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), checksum TEXT)`

// locked runs fn in a transaction that holds the migration lock, and commits it. Read committed
// makes fn see what the previous holder of the lock did, whatever the default isolation level is.
func (m *Migrator) locked(ctx context.Context, fn func(tx pgx.Tx) error) error {
	tx, err := m.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('github.com/kintsdev/norm-migrate'))`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, createMigrationsTable); err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// appliedVersions returns the recorded versions, newest first
func appliedVersions(ctx context.Context, tx pgx.Tx) ([]int64, error) {
	rows, err := tx.Query(ctx, `SELECT version FROM schema_migrations ORDER BY version DESC`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

// appliedChecksums returns the recorded checksums by version, empty where none was kept
func appliedChecksums(ctx context.Context, tx pgx.Tx) (map[int64]string, error) {
	rows, err := tx.Query(ctx, `SELECT version, COALESCE(checksum, '') FROM schema_migrations`)
	if err != nil {
		return nil, err
	}
	checksums := map[int64]string{}
	var version int64
	var checksum string
	_, err = pgx.ForEachRow(rows, []any{&version, &checksum}, func() error { checksums[version] = checksum; return nil })
	return checksums, err
}

// recordVersion marks a migration as applied; the checksum of source is kept with it
func recordVersion(ctx context.Context, tx pgx.Tx, version int64, source string) error {
	_, err := tx.Exec(ctx, `INSERT INTO schema_migrations(version, checksum) VALUES($1, $2)`, version, computeChecksum(source))
	return err
}

func removeVersion(ctx context.Context, tx pgx.Tx, version int64) error {
	_, err := tx.Exec(ctx, `DELETE FROM schema_migrations WHERE version = $1`, version)
	return err
}

// Plan computes a safe migration plan for given models (public schema)
func (m *Migrator) Plan(ctx context.Context, models ...any) (PlanResult, error) {
	return plan(ctx, m.pool, models)
}

func plan(ctx context.Context, db querier, models []any) (PlanResult, error) {
	// ensure migrations table exists in plan as safe
	plan := PlanResult{Statements: []string{createMigrationsTable}}
	tables, err := readSchema(ctx, db)
	if err != nil {
		return plan, err
	}

	infos := make([]modelInfo, len(models))
	modelTables := map[string]bool{"schema_migrations": true}
	for i, model := range models {
		infos[i] = parseModel(model)
		modelTables[infos[i].TableName] = true
	}
	// what the models declare, by table; several models may share one
	expected := map[string]*declared{}
	for _, mi := range infos {
		plan.planRename(tables, mi)
		existing, exists := tables[mi.TableName]
		want := generateCreateTableSQL(mi)
		if !exists {
			existing = &table{}
			plan.Statements = append(plan.Statements, want.Table)
		} else {
			plan.planColumns(existing, mi)
		}
		plan.planExtras(existing, want)
		if expected[mi.TableName] == nil {
			expected[mi.TableName] = &declared{columns: map[string]bool{}, indexes: map[string]bool{}, constraints: map[string]bool{}}
		}
		expected[mi.TableName].add(mi, want)
	}
	// destructive, each applied with opt-in only
	for _, name := range slices.Sorted(maps.Keys(tables)) {
		if want := expected[name]; want != nil {
			plan.planDrops(name, tables[name], want)
		} else if !modelTables[name] && tables[name].droppable {
			plan.TableDrops = append(plan.TableDrops, fmt.Sprintf("DROP TABLE IF EXISTS %s CASCADE", quoteIdent(name)))
			plan.Warnings = append(plan.Warnings, fmt.Sprintf("table %s exists in database but not in models; would be dropped with opt-in", name))
		}
	}
	return plan, nil
}

// planRename renames a table if its old name exists and its new one does not
func (p *PlanResult) planRename(tables map[string]*table, mi modelInfo) {
	old := tables[mi.RenameTableFrom]
	if mi.RenameTableFrom == "" || old == nil {
		return
	}
	if tables[mi.TableName] != nil {
		p.Warnings = append(p.Warnings, fmt.Sprintf("both tables %s and %s exist; manual migration likely required", mi.RenameTableFrom, mi.TableName))
		return
	}
	p.TableRenames = append(p.TableRenames, fmt.Sprintf("ALTER TABLE %s RENAME TO %s", quoteIdent(mi.RenameTableFrom), quoteIdent(mi.TableName)))
	// later checks work with the new name
	tables[mi.TableName] = old
	delete(tables, mi.RenameTableFrom)
}

// planColumns renames and adds columns and reports differences in type and nullability
func (p *PlanResult) planColumns(existing *table, mi modelInfo) {
	table := quoteIdent(mi.TableName)
	for _, f := range mi.Fields {
		name := quoteIdent(f.DBName)
		if old, ok := existing.columns[f.RenameFrom]; ok && f.RenameFrom != "" {
			if _, ok := existing.columns[f.DBName]; ok {
				p.Warnings = append(p.Warnings, fmt.Sprintf("both %s and %s exist on %s; manual data migration likely required", f.RenameFrom, f.DBName, mi.TableName))
			} else {
				p.Statements = append(p.Statements, fmt.Sprintf("ALTER TABLE %s RENAME COLUMN %s TO %s", table, quoteIdent(f.RenameFrom), name))
				existing.columns[f.DBName] = old
				delete(existing.columns, f.RenameFrom)
			}
		}

		have, ok := existing.columns[f.DBName]
		if !ok {
			stmt := "ALTER TABLE " + table + " ADD COLUMN IF NOT EXISTS " + name + " " + normalizeType(f)
			if f.Default != "" {
				stmt += " DEFAULT " + f.Default
			}
			p.Statements = append(p.Statements, stmt)
			continue
		}
		want := strings.ToLower(normalizeType(f))
		if want != "" && canonicalPgType(want) != have.dataType {
			p.Warnings = append(p.Warnings, fmt.Sprintf("type change for %s.%s: %s -> %s", mi.TableName, f.DBName, have.dataType, want))
			p.UnsafeStatements = append(p.UnsafeStatements, fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s TYPE %s USING %s::%s", table, name, want, name, want))
		}
		if f.NotNull && have.nullable {
			p.Warnings = append(p.Warnings, fmt.Sprintf("nullability change for %s.%s: NULLABLE -> NOT NULL", mi.TableName, f.DBName))
			p.UnsafeStatements = append(p.UnsafeStatements, fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s SET NOT NULL", table, name))
		}
	}
}

// planExtras creates the indexes, constraints and comments that are missing
func (p *PlanResult) planExtras(existing *table, want createTableSQL) {
	for _, idx := range want.Indexes {
		unique, ok := existing.indexes[idx.Name]
		if ok && unique == idx.Unique {
			continue
		}
		if ok {
			// has to be dropped first; without the opt-in the statement below changes nothing
			p.IndexDrops = append(p.IndexDrops, "DROP INDEX IF EXISTS "+quoteIdent(idx.Name))
			p.Warnings = append(p.Warnings, fmt.Sprintf("index %s exists with a different uniqueness; would be recreated with opt-in", idx.Name))
		}
		p.Statements = append(p.Statements, idx.SQL)
	}
	for _, c := range want.Constraints {
		if _, ok := existing.constraints[c.Name]; !ok {
			p.Statements = append(p.Statements, c.SQL)
		}
	}
	for _, c := range want.Comments {
		if existing.comments[c.Column] != c.Text {
			p.Statements = append(p.Statements, c.SQL)
		}
	}
}

// planDrops lists what the table has and its models do not declare. Of the indexes and foreign keys
// only those with a generated name count, because others may have been added by hand.
func (p *PlanResult) planDrops(name string, existing *table, want *declared) {
	for _, column := range slices.Sorted(maps.Keys(existing.columns)) {
		if !want.columns[strings.ToLower(column)] {
			p.DestructiveStatements = append(p.DestructiveStatements, fmt.Sprintf("ALTER TABLE %s DROP COLUMN %s", quoteIdent(name), quoteIdent(column)))
		}
	}
	for _, index := range slices.Sorted(maps.Keys(existing.indexes)) {
		if strings.HasPrefix(index, "idx_") && !want.indexes[index] {
			p.IndexDrops = append(p.IndexDrops, "DROP INDEX IF EXISTS "+quoteIdent(index))
		}
	}
	for _, constraint := range slices.Sorted(maps.Keys(existing.constraints)) {
		if strings.HasPrefix(constraint, "fk_") && existing.constraints[constraint] && !want.constraints[constraint] {
			p.ConstraintDrops = append(p.ConstraintDrops, fmt.Sprintf("ALTER TABLE %s DROP CONSTRAINT IF EXISTS %s", quoteIdent(name), quoteIdent(constraint)))
		}
	}
}

// declared is what the models of one table contain
type declared struct{ columns, indexes, constraints map[string]bool }

func (d *declared) add(mi modelInfo, sql createTableSQL) {
	for _, f := range mi.Fields {
		d.columns[strings.ToLower(f.DBName)] = true
	}
	for _, idx := range sql.Indexes {
		d.indexes[idx.Name] = true
	}
	for _, c := range sql.Constraints {
		d.constraints[c.Name] = true
	}
}

// ApplyOptions controls execution of destructive statements
type ApplyOptions struct {
	AllowDropColumns     bool
	AllowDropIndexes     bool
	AllowDropConstraints bool
	AllowDropTables      bool
}

// AutoMigrate applies the safe part of the plan: it creates, adds and renames, and drops nothing
func (m *Migrator) AutoMigrate(ctx context.Context, models ...any) error {
	return m.AutoMigrateWithOptions(ctx, ApplyOptions{}, models...)
}

// AutoMigrateWithOptions applies plan with additional options (e.g., allow drops)
func (m *Migrator) AutoMigrateWithOptions(ctx context.Context, opts ApplyOptions, models ...any) error {
	return m.locked(ctx, func(tx pgx.Tx) error {
		// planned under the lock, so that another instance cannot change the schema in between
		plan, err := plan(ctx, tx, models)
		if err != nil {
			return err
		}
		stmts := plan.TableRenames
		if opts.AllowDropIndexes { // before the statements that may recreate one
			stmts = append(stmts, plan.IndexDrops...)
		}
		stmts = append(stmts, plan.Statements...)
		if opts.AllowDropConstraints {
			stmts = append(stmts, plan.ConstraintDrops...)
		}
		if opts.AllowDropColumns {
			stmts = append(stmts, plan.DestructiveStatements...)
		}
		if opts.AllowDropTables {
			stmts = append(stmts, plan.TableDrops...)
		}
		for _, s := range stmts {
			if _, err := tx.Exec(ctx, s); err != nil {
				return err
			}
		}
		return recordPlan(ctx, tx, stmts)
	})
}

// recordPlan records the applied statements, unless the same ones are there already. The versions go
// down from -1, because the positive ones belong to migration files and Go migrations. A plan that
// only makes sure that schema_migrations exists counts for an empty table.
func recordPlan(ctx context.Context, tx pgx.Tx, stmts []string) error {
	isNew := `NOT EXISTS (SELECT 1 FROM schema_migrations WHERE checksum = $1)`
	if len(stmts) == 1 {
		isNew = `COUNT(*) = 0`
	}
	_, err := tx.Exec(ctx, `INSERT INTO schema_migrations(version, checksum)
		SELECT LEAST(MIN(version), 0) - 1, $1::text FROM schema_migrations HAVING `+isNew, computeChecksum(strings.Join(stmts, ";")))
	return err
}

// computeChecksum ignores the kind of line endings, which git may change
func computeChecksum(s string) string {
	sum := sha256.Sum256([]byte(strings.ReplaceAll(s, "\r\n", "\n")))
	return hex.EncodeToString(sum[:])
}

// pgTypeNames maps the other names of a type to the one used in plans
var pgTypeNames = map[string]string{
	"int": "integer", "int4": "integer", "serial": "integer", "serial4": "integer",
	"int8": "bigint", "bigserial": "bigint", "serial8": "bigint",
	"int2": "smallint", "smallserial": "smallint", "serial2": "smallint",
	"bool": "boolean", "float4": "real", "float8": "double precision", "float": "double precision",
	"decimal": "numeric", "character varying": "varchar", "character": "char", "bpchar": "char", "bit varying": "varbit",
	"timestamp with time zone": "timestamptz", "timestamp without time zone": "timestamp",
	"time with time zone": "timetz", "time without time zone": "time",
}

var pgTypeRe = regexp.MustCompile(`^([^(\[]*)(\([^)]*\))?([^\[]*)(\[.*)?$`)

// canonicalPgType gives the different spellings of a type, such as DECIMAL(10, 2) and numeric(10,2),
// one form, so that the type of a model can be compared with the one in the database
func canonicalPgType(dataType string) string {
	part := pgTypeRe.FindStringSubmatch(strings.ToLower(dataType))
	if part == nil {
		return strings.ToLower(dataType)
	}
	name := strings.Join(strings.Fields(part[1]+" "+part[3]), " ") // timestamp(3) with time zone
	name = cmp.Or(pgTypeNames[name], name)
	modifier := strings.ReplaceAll(part[2], " ", "")
	switch {
	case name == "numeric" && modifier != "" && !strings.Contains(modifier, ","):
		modifier = strings.TrimSuffix(modifier, ")") + ",0)"
	case name == "char" && modifier == "":
		modifier = "(1)"
	}
	if part[4] != "" { // Postgres ignores the size and number of array dimensions
		modifier += "[]"
	}
	return name + modifier
}
