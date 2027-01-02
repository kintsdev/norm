package norm

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	core "github.com/kintsdev/norm/internal/core"
	sqlutil "github.com/kintsdev/norm/internal/sqlutil"
)

// QueryBuilder provides a fluent API for building SQL queries
type QueryBuilder struct {
	kn      *KintsNorm
	exec    dbExecuter
	tx      *txImpl // set when the builder belongs to a transaction
	table   string
	columns []string
	joins   []string
	wheres  []string
	args    []any
	orderBy string
	limit   int
	offset  int
	raw     string
	isRaw   bool
	// write ops
	op            string // "insert" | "update" | "delete"
	deleteHard    bool   // when true, build hard DELETE instead of soft delete
	allRows       bool   // allow Delete and ExecUpdate without a condition
	insertColumns []string
	insertRows    [][]any
	returningCols []string
	conflictCols  []string
	updateSetExpr string
	updateSetArgs []any
	// keyset
	afterColumn  string
	afterValue   any
	beforeColumn string
	beforeValue  any
	// cache options
	cacheKey   string
	cacheTTL   time.Duration
	invalidate []string
	// logging
	forceDebug bool
	// soft delete scoping
	qbSoftMode         qbSoftDeleteMode
	modelHasSoftDelete bool
	err                error
}

// qbSoftDeleteMode controls soft-delete scoping for QueryBuilder
type qbSoftDeleteMode int

// condition returns the condition of the mode on a table with a deleted_at column, if there is one
func (mode qbSoftDeleteMode) condition() string {
	switch mode {
	case qbSoftModeOnlyTrashed:
		return "deleted_at IS NOT NULL"
	case qbSoftModeDefault:
		return "deleted_at IS NULL"
	}
	return ""
}

const (
	qbSoftModeDefault qbSoftDeleteMode = iota
	qbSoftModeWithTrashed
	qbSoftModeOnlyTrashed
)

// Query creates a new query builder. Reads go to the read pool when one is configured.
func (kn *KintsNorm) Query() *QueryBuilder { return &QueryBuilder{kn: kn, exec: kn.executer()} }

// Model initializes a new query builder and sets its table name inferred from the provided model type.
// Usage: kn.Model(&User{}).Where("id = ?", 1).First(ctx, &u)
func (kn *KintsNorm) Model(model any) *QueryBuilder {
	qb := kn.Query()
	return qb.Model(model)
}

// QuoteIdentifier safely quotes a SQL identifier by wrapping in double quotes and escaping embedded quotes
func QuoteIdentifier(identifier string) string { return sqlutil.QuoteIdentifier(identifier) }

// TableQ sets the table using quoted identifier(s) (supports schema-qualified like schema.table)
func (qb *QueryBuilder) TableQ(name string) *QueryBuilder {
	qb.table = sqlutil.QuoteQualified(name)
	// unknown model; do not assume soft-delete
	qb.modelHasSoftDelete = false
	return qb
}

// SelectQ appends quoted column identifiers
func (qb *QueryBuilder) SelectQ(columns ...string) *QueryBuilder {
	for _, c := range columns {
		qb.columns = append(qb.columns, sqlutil.QuoteQualified(c))
	}
	return qb
}

// SelectQI appends fully quoted identifiers as-is (does not split on '.')
// Useful for columns that themselves contain dots in their names
func (qb *QueryBuilder) SelectQI(columns ...string) *QueryBuilder {
	for _, c := range columns {
		qb.columns = append(qb.columns, QuoteIdentifier(c))
	}
	return qb
}

// UsePrimary routes subsequent calls (Query/Find/First/Last) through the primary pool (overrides auto read routing).
// A builder of a transaction stays on the transaction.
func (qb *QueryBuilder) UsePrimary() *QueryBuilder { return qb.usePool(qb.kn.pool) }

func (qb *QueryBuilder) usePool(pool *pgxpool.Pool) *QueryBuilder {
	if qb.tx == nil {
		qb.exec = qb.kn.guard(pool)
	}
	return qb
}

// Debug enables debug logging for this builder chain regardless of global LogMode
func (qb *QueryBuilder) Debug() *QueryBuilder {
	qb.forceDebug = true
	return qb
}

// UseReadPool forces using the read pool for reads even if no auto routing is enabled.
// A builder of a transaction stays on the transaction.
// Note: Do not use this for writes; Exec/insert/update/delete should go to primary
func (qb *QueryBuilder) UseReadPool() *QueryBuilder { return qb.usePool(qb.kn.ReadPool()) }

func (qb *QueryBuilder) Table(name string) *QueryBuilder {
	qb.table = name
	// unknown model; do not assume soft-delete
	qb.modelHasSoftDelete = false
	return qb
}

// Model sets the table name by inferring it from a provided model type/value.
// It follows the same convention used by the repository: the model's TableName method if it has one,
// otherwise snake_case(type name) + "s".
// Examples:
//
//	qb.Model(&User{})
//	qb.Model(User{})
func (qb *QueryBuilder) Model(model any) *QueryBuilder {
	t := reflect.TypeOf(model)
	if t == nil {
		return qb
	}
	if core.Deref(t).Kind() != reflect.Struct {
		qb.setError(fmt.Errorf("model must be a struct, not %s", t))
		return qb
	}
	qb.table = tableName(t)
	qb.modelHasSoftDelete = core.StructMapper(t).HasSoftDelete
	return qb
}

// tableName returns the table of a model type as SQL. A name from TableName() is quoted as one
// identifier, like AutoMigrate does.
func tableName(t reflect.Type) string {
	name, custom := core.TableName(t)
	if custom {
		return QuoteIdentifier(name)
	}
	return name
}

func (qb *QueryBuilder) Select(columns ...string) *QueryBuilder {
	qb.columns = append(qb.columns, columns...)
	return qb
}

func (qb *QueryBuilder) Join(table, on string) *QueryBuilder {
	qb.joins = append(qb.joins, "JOIN "+table+" ON "+on)
	return qb
}

// InnerJoin appends an INNER JOIN clause (alias of Join)
func (qb *QueryBuilder) InnerJoin(table, on string) *QueryBuilder {
	return qb.Join(table, on)
}

// LeftJoin appends a LEFT JOIN clause
func (qb *QueryBuilder) LeftJoin(table, on string) *QueryBuilder {
	qb.joins = append(qb.joins, "LEFT JOIN "+table+" ON "+on)
	return qb
}

// RightJoin appends a RIGHT JOIN clause
func (qb *QueryBuilder) RightJoin(table, on string) *QueryBuilder {
	qb.joins = append(qb.joins, "RIGHT JOIN "+table+" ON "+on)
	return qb
}

// FullJoin appends a FULL JOIN clause
func (qb *QueryBuilder) FullJoin(table, on string) *QueryBuilder {
	qb.joins = append(qb.joins, "FULL JOIN "+table+" ON "+on)
	return qb
}

// CrossJoin appends a CROSS JOIN clause (no ON condition)
func (qb *QueryBuilder) CrossJoin(table string) *QueryBuilder {
	qb.joins = append(qb.joins, "CROSS JOIN "+table)
	return qb
}

// Where adds a condition with '?' placeholders. They are numbered here, after the args of earlier
// conditions, so Where and WhereNamed can be mixed in any order. Write "??" for a literal '?'.
func (qb *QueryBuilder) Where(condition string, args ...any) *QueryBuilder {
	qb.wheres = append(qb.wheres, qb.bind(condition, len(qb.args)+1, args))
	qb.args = append(qb.args, args...)
	return qb
}

// bind numbers the '?' placeholders of an SQL fragment from start on
func (qb *QueryBuilder) bind(sql string, start int, args []any) string {
	if len(args) == 0 {
		return sqlutil.UnescapeQMarks(sql)
	}
	converted, n := sqlutil.ConvertQMarks(sql, start)
	if n > len(args) {
		qb.setError(fmt.Errorf("%d placeholders but %d arguments in %q (write ?? for a literal question mark)", n, len(args), sql))
	}
	return converted
}

// WhereNamed adds a WHERE clause with named parameters, converting :name to $n and appending args by map order
func (qb *QueryBuilder) WhereNamed(condition string, namedArgs map[string]any) *QueryBuilder {
	conv, ordered, err := sqlutil.ConvertNamedToPgPlaceholders(condition, namedArgs)
	if err != nil {
		qb.setError(err)
		return qb
	}
	qb.wheres = append(qb.wheres, sqlutil.RenumberPlaceholders(conv, len(qb.args)))
	qb.args = append(qb.args, ordered...)
	return qb
}

func (qb *QueryBuilder) OrderBy(ob string) *QueryBuilder { qb.orderBy = ob; return qb }
func (qb *QueryBuilder) Limit(n int) *QueryBuilder       { qb.limit = n; return qb }
func (qb *QueryBuilder) Offset(n int) *QueryBuilder      { qb.offset = n; return qb }

// Keyset pagination helpers
func (qb *QueryBuilder) After(column string, value any) *QueryBuilder {
	qb.afterColumn = column
	qb.afterValue = value
	return qb
}
func (qb *QueryBuilder) Before(column string, value any) *QueryBuilder {
	qb.beforeColumn = column
	qb.beforeValue = value
	return qb
}

func (qb *QueryBuilder) Raw(sql string, args ...any) *QueryBuilder {
	qb.raw = qb.bind(sql, 1, args)
	qb.args = append(qb.args, args...)
	qb.isRaw = true
	return qb
}

// RawNamed sets a raw SQL with :name placeholders
func (qb *QueryBuilder) RawNamed(sql string, namedArgs map[string]any) *QueryBuilder {
	conv, ordered, err := sqlutil.ConvertNamedToPgPlaceholders(sql, namedArgs)
	if err != nil {
		qb.setError(err)
		return qb
	}
	qb.raw = conv
	qb.args = append(qb.args, ordered...)
	qb.isRaw = true
	return qb
}

// WhereCond adds a typed Condition built by helpers in conditions.go
func (qb *QueryBuilder) WhereCond(c Condition) *QueryBuilder {
	return qb.Where(c.Expr, c.Args...)
}

// WithCacheKey enables read-through caching for Find/First on this builder. TTL<=0 means no Set.
func (qb *QueryBuilder) WithCacheKey(key string, ttl time.Duration) *QueryBuilder {
	qb.cacheKey = key
	qb.cacheTTL = ttl
	return qb
}

// WithInvalidateKeys sets keys to invalidate after write operations (Exec/Insert/Update/Delete)
func (qb *QueryBuilder) WithInvalidateKeys(keys ...string) *QueryBuilder {
	qb.invalidate = append(qb.invalidate, keys...)
	return qb
}

// WithTrashed includes soft-deleted rows (deleted_at IS NOT NULL or NULL) in results
func (qb *QueryBuilder) WithTrashed() *QueryBuilder { qb.qbSoftMode = qbSoftModeWithTrashed; return qb }

// OnlyTrashed restricts to only soft-deleted rows (deleted_at IS NOT NULL)
func (qb *QueryBuilder) OnlyTrashed() *QueryBuilder { qb.qbSoftMode = qbSoftModeOnlyTrashed; return qb }

// Unscoped is an alias of WithTrashed (GORM-compatible naming)
func (qb *QueryBuilder) Unscoped() *QueryBuilder { return qb.WithTrashed() }

func (qb *QueryBuilder) setError(err error) {
	if err == nil || qb.err != nil {
		return
	}
	qb.err = &ORMError{Code: ErrCodeValidation, Message: err.Error(), Internal: err}
}

func quoteIdentifiers(names []string) []string {
	if len(names) == 0 {
		return nil
	}
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = sqlutil.QuoteQualified(name)
	}
	return quoted
}

func (qb *QueryBuilder) buildSelect() (string, []any) {
	if qb.isRaw {
		// Add explicit type casts to placeholders based on Go arg types to help Postgres infer types in raw queries
		return addTypeCastsToPlaceholders(qb.raw, qb.args), qb.args
	}
	cols := "*"
	if len(qb.columns) > 0 {
		cols = strings.Join(qb.columns, ", ")
	}
	var sb strings.Builder
	sb.Grow(len(cols) + len(qb.table) + 128) // enough for most queries
	sb.WriteString("SELECT ")
	sb.WriteString(cols)
	sb.WriteString(" FROM ")
	sb.WriteString(qb.table)
	if len(qb.joins) > 0 {
		sb.WriteString(" ")
		sb.WriteString(strings.Join(qb.joins, " "))
	}
	var onStack [8]string // enough for most queries
	conditions := append(onStack[:0], qb.wheres...)
	if c := qb.qbSoftMode.condition(); qb.modelHasSoftDelete && c != "" {
		conditions = append(conditions, c)
	}
	args := slices.Clip(qb.args)
	if keyset, keysetArgs := qb.buildKeysetPredicate(len(args)); keyset != "" {
		conditions = append(conditions, keyset)
		args = append(args, keysetArgs...)
	}
	writeWhere(&sb, conditions)
	if qb.orderBy != "" {
		sb.WriteString(" ORDER BY ")
		sb.WriteString(qb.orderBy)
	}
	if qb.limit > 0 {
		sb.WriteString(" LIMIT ")
		sb.WriteString(strconv.Itoa(qb.limit))
	}
	if qb.offset > 0 {
		sb.WriteString(" OFFSET ")
		sb.WriteString(strconv.Itoa(qb.offset))
	}
	return sb.String(), args
}

func whereSQL(conditions []string) string {
	var sb strings.Builder
	writeWhere(&sb, conditions)
	return sb.String()
}

// writeWhere joins conditions with AND. One that may contain an OR is put in parentheses, because AND
// binds tighter and would leave a part of it outside of the other conditions.
func writeWhere(sb *strings.Builder, conditions []string) {
	for i, c := range conditions {
		if i == 0 {
			sb.WriteString(" WHERE ")
		} else {
			sb.WriteString(" AND ")
		}
		if len(conditions) > 1 && mayContainOr(c) {
			sb.WriteByte('(')
			sb.WriteString(c)
			sb.WriteByte(')')
		} else {
			sb.WriteString(c)
		}
	}
}

func mayContainOr(condition string) bool {
	for i := 1; i < len(condition); i++ {
		if condition[i]|0x20 == 'r' && condition[i-1]|0x20 == 'o' {
			return true
		}
	}
	return false
}

// addTypeCastsToPlaceholders appends ::PGTYPE to $n placeholders based on arg types when not already cast
func addTypeCastsToPlaceholders(sql string, args []any) string {
	if len(args) == 0 {
		return sql
	}
	return sqlutil.RewritePlaceholders(sql, func(out *strings.Builder, n int, rest string) {
		sqlutil.WritePlaceholder(out, n)
		if n < 1 || n > len(args) || strings.HasPrefix(rest, "::") {
			return
		}
		cast := pgTypeForArg(args[n-1])
		if cast == "" && nextIsNullTest(rest) {
			cast = "TEXT" // Postgres has nothing to infer a type from in "$1 IS NULL"
		}
		if cast != "" {
			out.WriteString("::" + cast)
		}
	})
}

func nextIsNullTest(sql string) bool {
	var next []string
	for _, token := range sqlutil.Tokens(sql) {
		if next = append(next, strings.ToLower(token)); len(next) == 3 {
			break
		}
	}
	text := strings.Join(next, " ")
	return strings.HasPrefix(text, "is null") || strings.HasPrefix(text, "is not null")
}

// pgTypeForArg returns the Postgres type of an argument of a built-in type, and "" for all others,
// such as nil and slices: Postgres infers those from the context
func pgTypeForArg(arg any) string {
	if arg == nil {
		return ""
	}
	t := core.Deref(reflect.TypeOf(arg))
	switch {
	case t == reflect.TypeFor[time.Time]():
		return "TIMESTAMPTZ"
	case t == reflect.TypeFor[[]byte]():
		return "BYTEA"
	case t.Kind() == reflect.String:
		return "TEXT"
	case t.PkgPath() != "":
		return ""
	}
	switch t.Kind() {
	case reflect.Int8, reflect.Int16, reflect.Int32, reflect.Uint8, reflect.Uint16, reflect.Uint32:
		return "INTEGER"
	case reflect.Int, reflect.Int64, reflect.Uint, reflect.Uint64:
		return "BIGINT"
	case reflect.Float32:
		return "REAL"
	case reflect.Float64:
		return "DOUBLE PRECISION"
	case reflect.Bool:
		return "BOOLEAN"
	}
	return ""
}

// Find runs the query and appends the rows to dest, a pointer to a slice of structs, struct pointers
// or map[string]any. A value that does not fit its field is an error.
func (qb *QueryBuilder) Find(ctx context.Context, dest any) error {
	_, err := qb.find(ctx, dest, 0)
	return err
}

// find runs the query and appends at most limit rows (0: all) to dest. It returns their number.
func (qb *QueryBuilder) find(ctx context.Context, dest any, limit int) (int, error) {
	if qb.err != nil {
		return 0, qb.err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	query, args := qb.buildSelect()
	// The cache holds maps only. A transaction does not use it: what it reads may never be committed.
	maps, ok := dest.(*[]map[string]any)
	if !ok || maps == nil || qb.cacheKey == "" || qb.kn.cache == nil || qb.tx != nil {
		return qb.fetch(ctx, query, args, dest, limit)
	}
	rows, hit := qb.cachedRows(ctx)
	if !hit {
		if _, err := qb.fetch(ctx, query, args, &rows, 0); err != nil {
			return 0, err
		}
		if qb.cacheTTL > 0 {
			if data, err := encodeCachedRows(rows); err == nil {
				_ = qb.kn.cache.Set(ctx, qb.cacheKey, data, qb.cacheTTL)
			}
		}
	}
	if limit > 0 && len(rows) > limit {
		rows = rows[:limit]
	}
	*maps = append(*maps, rows...)
	return len(rows), nil
}

// read runs the query and calls scan for at most limit rows (0: all). It returns their number.
func (qb *QueryBuilder) read(ctx context.Context, limit int, scan func(pgx.Rows) error) (int, error) {
	if qb.err != nil {
		return 0, qb.err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	query, args := qb.buildSelect()
	return qb.statement(query, args).rows(ctx, qb.exec.Query, limit, scan)
}

// find is a query and what to do with each of its rows
type find struct {
	qb   *QueryBuilder
	scan func(pgx.Rows) error
}

// findTogether runs queries of the same executor in one round trip, or one by one when the executor
// takes no batches
func findTogether(ctx context.Context, finds ...find) error {
	statements := make([]statement, len(finds))
	readOnly := true
	for i, f := range finds {
		if f.qb.err != nil {
			return f.qb.err
		}
		query, args := f.qb.buildSelect()
		statements[i] = f.qb.statement(query, args)
		readOnly = readOnly && sqlutil.IsReadOnly(query)
	}
	sender, ok := target(finds[0].qb.exec, readOnly).(batchSender)
	if !ok {
		for _, f := range finds {
			if _, err := f.qb.read(ctx, 0, f.scan); err != nil {
				return err
			}
		}
		return nil
	}
	return sendBatch(ctx, sender, statements, func(i int, results pgx.BatchResults) error {
		_, err := statements[i].rows(ctx, queryOf(results), 0, finds[i].scan)
		return err
	})
}

func (qb *QueryBuilder) cachedRows(ctx context.Context) ([]map[string]any, bool) {
	data, ok, err := qb.kn.cache.Get(ctx, qb.cacheKey)
	if err != nil || !ok {
		return nil, false
	}
	rows, err := decodeCachedRows(data)
	return rows, err == nil
}

// fetch runs a statement that returns rows and appends at most limit of them (0: all) to dest
func (qb *QueryBuilder) fetch(ctx context.Context, query string, args []any, dest any, limit int) (int, error) {
	appendRow, err := rowAppender(dest, qb.limit)
	if err != nil {
		return 0, err
	}
	return qb.statement(query, args).rows(ctx, qb.exec.Query, limit, appendRow)
}

func (qb *QueryBuilder) statement(query string, args []any) statement {
	return statement{kn: qb.kn, query: query, args: args, debug: qb.forceDebug}
}

// run executes a statement that returns no rows and then drops the cache keys that it makes stale
func (qb *QueryBuilder) run(ctx context.Context, query string, args []any) (int64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	n, err := qb.statement(query, args).exec(ctx, qb.exec)
	if err != nil {
		return 0, err
	}
	qb.invalidateKeys(ctx)
	return n, nil
}

// runReturning is run for statements with RETURNING
func (qb *QueryBuilder) runReturning(ctx context.Context, query string, args []any, dest any) (int64, error) {
	if maps, ok := dest.(*[]map[string]any); !ok || maps == nil {
		return 0, &ORMError{Code: ErrCodeValidation, Message: "dest must be *[]map[string]any for RETURNING"}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	n, err := qb.fetch(ctx, query, args, dest, 0)
	if err != nil {
		return int64(n), err
	}
	qb.invalidateKeys(ctx)
	return int64(n), nil
}

// invalidateKeys drops the keys of WithInvalidateKeys, in a transaction only once it has committed
func (qb *QueryBuilder) invalidateKeys(ctx context.Context) {
	if qb.tx != nil {
		qb.tx.invalidate = append(qb.tx.invalidate, qb.invalidate...)
		return
	}
	qb.kn.invalidateCache(ctx, qb.invalidate)
}

// First applies LIMIT 1 and scans the first row into dest (pointer to struct or *[]map[string]any with length 1)
func (qb *QueryBuilder) First(ctx context.Context, dest any) error {
	qb.limit = 1
	target := reflect.ValueOf(dest)
	isStruct := target.Kind() == reflect.Pointer && target.Elem().Kind() == reflect.Struct
	rows := dest
	if isStruct {
		rows = reflect.New(reflect.SliceOf(target.Elem().Type())).Interface()
	}
	n, err := qb.find(ctx, rows, 1)
	if err != nil {
		return err
	}
	if n == 0 {
		return &ORMError{Code: ErrCodeNotFound, Message: "not found"}
	}
	if isStruct {
		target.Elem().Set(reflect.ValueOf(rows).Elem().Index(0))
	}
	return nil
}

// Last requires an explicit OrderBy to be set; applies LIMIT 1 and returns the last row per ordering
func (qb *QueryBuilder) Last(ctx context.Context, dest any) error {
	if strings.TrimSpace(qb.orderBy) == "" {
		return &ORMError{Code: ErrCodeValidation, Message: "Last requires OrderBy to be set"}
	}
	terms := parseOrderBy(qb.orderBy)
	reversed := make([]string, len(terms))
	for i, t := range terms {
		reversed[i] = t.reverse()
	}
	qb.orderBy = strings.Join(reversed, ", ")
	return qb.First(ctx, dest)
}

// buildDelete builds a DELETE statement from the current builder state
func (qb *QueryBuilder) buildDelete() (string, []any) {
	if qb.deleteHard {
		return "DELETE FROM " + qb.table + whereSQL(qb.wheres), qb.args
	}
	// Default: soft delete by setting deleted_at, with a guard to avoid re-deleting already deleted rows
	conditions := append(slices.Clone(qb.wheres), "deleted_at IS NULL")
	return "UPDATE " + qb.table + " SET deleted_at = NOW()" + whereSQL(conditions), qb.args
}

// Delete executes a DELETE FROM ... WHERE ... and returns rows affected
func (qb *QueryBuilder) Delete(ctx context.Context) (int64, error) {
	if err := qb.checkWrite(); err != nil {
		return 0, err
	}
	query, args := qb.buildDelete()
	return qb.run(ctx, query, args)
}

// HardDelete opts into hard delete for this builder chain
func (qb *QueryBuilder) HardDelete() *QueryBuilder {
	qb.deleteHard = true
	return qb
}

// AllRows lets Delete and ExecUpdate run without a condition. Without it they return an error then,
// because a forgotten Where would change the whole table.
func (qb *QueryBuilder) AllRows() *QueryBuilder {
	qb.allRows = true
	return qb
}

// checkWrite returns the error of a Delete or ExecUpdate that must not run
func (qb *QueryBuilder) checkWrite() error {
	if qb.err == nil && !qb.allRows && len(qb.wheres) == 0 {
		return &ORMError{Code: ErrCodeValidation, Message: "no condition: add Where, or AllRows to change every row of " + qb.table}
	}
	return qb.err
}

// Exec executes a raw statement
func (qb *QueryBuilder) Exec(ctx context.Context) error {
	if qb.err != nil {
		return qb.err
	}
	if !qb.isRaw {
		return errors.New("Exec only allowed with Raw query")
	}
	_, err := qb.run(ctx, qb.raw, qb.args)
	return err
}

// Insert builder
func (qb *QueryBuilder) Insert(columns ...string) *QueryBuilder {
	qb.op = "insert"
	qb.insertColumns = columns
	return qb
}
func (qb *QueryBuilder) Values(values ...any) *QueryBuilder {
	qb.insertRows = append(qb.insertRows, values)
	return qb
}
func (qb *QueryBuilder) ValuesRows(rows [][]any) *QueryBuilder {
	qb.insertRows = append(qb.insertRows, rows...)
	return qb
}
func (qb *QueryBuilder) Returning(cols ...string) *QueryBuilder  { qb.returningCols = cols; return qb }
func (qb *QueryBuilder) OnConflict(cols ...string) *QueryBuilder { qb.conflictCols = cols; return qb }
func (qb *QueryBuilder) DoUpdateSet(setExpr string, args ...any) *QueryBuilder {
	qb.updateSetExpr = qb.bind(setExpr, 1, args)
	qb.updateSetArgs = args
	return qb
}

func (qb *QueryBuilder) buildInsert() (string, []any) {
	var sb strings.Builder
	sb.WriteString("INSERT INTO ")
	sb.WriteString(qb.table)
	if len(qb.insertColumns) > 0 {
		sb.WriteString(" (")
		sb.WriteString(strings.Join(quoteIdentifiers(qb.insertColumns), ", "))
		sb.WriteString(")")
	}
	sb.WriteString(" VALUES ")
	// Pre-count total args
	totalArgs := 0
	for _, r := range qb.insertRows {
		totalArgs += len(r)
	}
	args := make([]any, 0, totalArgs)
	argIdx := 1
	for ri, r := range qb.insertRows {
		if ri > 0 {
			sb.WriteString(", ")
		}
		sb.WriteByte('(')
		for ci := range r {
			if ci > 0 {
				sb.WriteString(", ")
			}
			sb.WriteByte('$')
			sb.WriteString(strconv.Itoa(argIdx))
			argIdx++
		}
		sb.WriteByte(')')
		args = append(args, r...)
	}
	if len(qb.conflictCols) > 0 {
		sb.WriteString(" ON CONFLICT (")
		sb.WriteString(strings.Join(quoteIdentifiers(qb.conflictCols), ", "))
		sb.WriteString(") ")
		if qb.updateSetExpr != "" {
			sb.WriteString("DO UPDATE SET ")
			// continue numbering after the insert args
			sb.WriteString(sqlutil.RenumberPlaceholders(qb.updateSetExpr, len(args)))
			args = append(args, qb.updateSetArgs...)
		} else {
			sb.WriteString("DO NOTHING")
		}
	}
	if len(qb.returningCols) > 0 {
		sb.WriteString(" RETURNING ")
		sb.WriteString(strings.Join(quoteIdentifiers(qb.returningCols), ", "))
	}
	return sb.String(), args
}

// ExecInsert runs the insert. With Returning, dest must be *[]map[string]any.
func (qb *QueryBuilder) ExecInsert(ctx context.Context, dest any) (int64, error) {
	if qb.err != nil {
		return 0, qb.err
	}
	if qb.op != "insert" {
		return 0, errors.New("not an insert operation")
	}
	query, args := qb.buildInsert()
	if len(qb.returningCols) > 0 {
		return qb.runReturning(ctx, query, args, dest)
	}
	return qb.run(ctx, query, args)
}

// Update builder (simple form): provide SET expr and args
func (qb *QueryBuilder) Set(setExpr string, args ...any) *QueryBuilder {
	qb.op = "update"
	qb.updateSetExpr = qb.bind(setExpr, 1, args)
	qb.updateSetArgs = args
	return qb
}

func (qb *QueryBuilder) buildUpdate() (string, []any) {
	var sb strings.Builder
	sb.WriteString("UPDATE ")
	sb.WriteString(qb.table)
	sb.WriteString(" SET ")
	sb.WriteString(qb.updateSetExpr)
	// continue numbering after the SET placeholders
	sb.WriteString(sqlutil.RenumberPlaceholders(whereSQL(qb.wheres), len(qb.updateSetArgs)))
	if len(qb.returningCols) > 0 {
		sb.WriteString(" RETURNING ")
		sb.WriteString(strings.Join(quoteIdentifiers(qb.returningCols), ", "))
	}
	return sb.String(), slices.Concat(qb.updateSetArgs, qb.args)
}

// ExecUpdate runs the update. With Returning, dest must be *[]map[string]any.
func (qb *QueryBuilder) ExecUpdate(ctx context.Context, dest any) (int64, error) {
	if err := qb.checkWrite(); err != nil {
		return 0, err
	}
	if qb.op != "update" {
		return 0, errors.New("not an update operation")
	}
	query, args := qb.buildUpdate()
	if len(qb.returningCols) > 0 {
		return qb.runReturning(ctx, query, args, dest)
	}
	return qb.run(ctx, query, args)
}

// InsertStruct inserts a struct using its `db` tags. Zero values with an auto_increment or default: tag
// are skipped to allow DB defaults
func (qb *QueryBuilder) InsertStruct(ctx context.Context, entity any) (int64, error) {
	v, err := structValue(entity)
	if err != nil {
		return 0, err
	}
	columns := insertColumnsOf(v, true)
	names := make([]string, len(columns.written))
	for i, f := range columns.written {
		names[i] = f.Column
	}
	return qb.Insert(names...).Values(columns.args(v)...).ExecInsert(ctx, nil)
}

// structValue returns the struct that a model or a pointer to one holds
func structValue(entity any) (reflect.Value, error) {
	v := reflect.ValueOf(entity)
	for v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return v, &ORMError{Code: ErrCodeValidation, Message: fmt.Sprintf("entity must be a struct or a non-nil pointer to one, not %T", entity)}
	}
	return v, nil
}

// fieldValue returns what a field of a struct holds. Interface copies every value to the heap; the
// runtime has the bools and small integers there already.
func fieldValue(v reflect.Value, f *core.Field) any {
	switch field := v.FieldByIndex(f.Index); field.Type() {
	case reflect.TypeFor[bool]():
		return field.Bool()
	case reflect.TypeFor[int64]():
		return field.Int()
	default:
		return field.Interface()
	}
}

// insertColumns are the fields of a struct that an INSERT writes, and those that it leaves to the
// database to fill in
type insertColumns struct{ written, filled []*core.Field }

// insertColumnsOf sorts the fields of a struct. The database fills in zero values of auto_increment
// fields, and those of default: fields unless keep names their column. A non-zero auto_increment
// primary key is only written when withKey is set or keep names it.
func insertColumnsOf(v reflect.Value, withKey bool, keep ...string) insertColumns {
	fields := core.StructMapper(v.Type()).Fields
	n := len(fields)
	both := make([]*core.Field, 2*n)
	columns := insertColumns{written: both[:0:n], filled: both[n:n]}
	for i := range fields {
		f := &fields[i]
		if leftToDatabase(f, v, withKey, keep) {
			columns.filled = append(columns.filled, f)
		} else {
			columns.written = append(columns.written, f)
		}
	}
	return columns
}

func leftToDatabase(f *core.Field, v reflect.Value, withKey bool, keep []string) bool {
	if !f.HasDefault && !f.AutoIncrement {
		return false
	}
	zero := v.FieldByIndex(f.Index).IsZero()
	if f.AutoIncrement && zero {
		return true
	}
	kept := slices.ContainsFunc(keep, func(column string) bool { return strings.EqualFold(column, f.Column) })
	return !kept && (f.HasDefault && zero || f.AutoIncrement && f.PrimaryKey && !withKey)
}

// fit reports whether insertColumnsOf returns the same columns for another struct of the type
func (c insertColumns) fit(v reflect.Value) bool {
	for _, f := range c.written {
		if leftToDatabase(f, v, false, nil) {
			return false
		}
	}
	for _, f := range c.filled {
		if !leftToDatabase(f, v, false, nil) {
			return false
		}
	}
	return true
}

// args returns the values to write, one row after the other
func (c insertColumns) args(rows ...reflect.Value) []any {
	args := make([]any, 0, len(rows)*len(c.written))
	for _, v := range rows {
		for _, f := range c.written {
			args = append(args, fieldValue(v, f))
		}
	}
	return args
}

// UpdateStructByPK updates a row by its primary key using `db` tags
func (qb *QueryBuilder) UpdateStructByPK(ctx context.Context, entity any, pkColumn string) (int64, error) {
	v, err := structValue(entity)
	if err != nil {
		return 0, err
	}
	sets := []string{}
	args := []any{}
	var id any
	for _, f := range core.StructMapper(v.Type()).Fields {
		value := fieldValue(v, &f)
		if strings.EqualFold(f.Column, pkColumn) {
			id = value
			continue
		}
		sets = append(sets, f.Quoted+" = ?")
		args = append(args, value)
	}
	if id == nil {
		return 0, &ORMError{Code: ErrCodeValidation, Message: "missing primary key value"}
	}
	return qb.Set(strings.Join(sets, ", "), args...).Where(sqlutil.QuoteQualified(pkColumn)+" = ?", id).ExecUpdate(ctx, nil)
}

// buildKeysetPredicate compares the After and Before columns in the direction they are ordered by
func (qb *QueryBuilder) buildKeysetPredicate(argBase int) (string, []any) {
	var parts []string
	var args []any
	add := func(column, asc, desc string, value any) {
		if column == "" {
			return
		}
		op := asc
		if qb.ordersDescending(column) {
			op = desc
		}
		args = append(args, value)
		parts = append(parts, sqlutil.QuoteQualified(column)+op+strconv.Itoa(argBase+len(args)))
	}
	add(qb.afterColumn, " > $", " < $", qb.afterValue)
	add(qb.beforeColumn, " < $", " > $", qb.beforeValue)
	return strings.Join(parts, " AND "), args
}

// ordersDescending reports the direction of column in ORDER BY, and that of the first term when the
// column is not there by name
func (qb *QueryBuilder) ordersDescending(column string) bool {
	unquoted := func(name string) string { return strings.ReplaceAll(name, `"`, "") }
	lastPart := func(name string) string { return name[strings.LastIndexByte(name, '.')+1:] }
	column = unquoted(column)
	terms := parseOrderBy(qb.orderBy)
	for _, t := range terms {
		name := unquoted(t.expr)
		qualified := strings.Contains(name, ".") && strings.Contains(column, ".")
		if strings.EqualFold(name, column) || !qualified && strings.EqualFold(lastPart(name), lastPart(column)) {
			return t.desc
		}
	}
	return terms[0].desc
}

// orderTerm is one expression of an ORDER BY list
type orderTerm struct {
	expr  string
	desc  bool
	nulls string // "first", "last" or "" when not given
}

func parseOrderBy(orderBy string) []orderTerm {
	var terms []orderTerm
	for _, text := range sqlutil.SplitTopLevel(orderBy, ',') {
		t := orderTerm{expr: strings.TrimSpace(text)}
		if rest, last := cutLastWord(t.expr); last == "first" || last == "last" {
			if expr, word := cutLastWord(rest); word == "nulls" {
				t.expr, t.nulls = expr, last
			}
		}
		if expr, direction := cutLastWord(t.expr); direction == "asc" || direction == "desc" {
			t.expr, t.desc = expr, direction == "desc"
		}
		terms = append(terms, t)
	}
	return terms
}

// cutLastWord splits the last word, in lower case, off an expression
func cutLastWord(s string) (rest, word string) {
	rest = strings.TrimRightFunc(s, func(r rune) bool { return r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r) })
	return strings.TrimSpace(rest), strings.ToLower(s[len(rest):])
}

func (t orderTerm) reverse() string {
	sql := t.expr + " DESC"
	if t.desc {
		sql = t.expr + " ASC"
	}
	switch t.nulls {
	case "first":
		sql += " NULLS LAST"
	case "last":
		sql += " NULLS FIRST"
	}
	return sql
}
