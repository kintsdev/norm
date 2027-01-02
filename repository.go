package norm

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	core "github.com/kintsdev/norm/internal/core"
	sqlutil "github.com/kintsdev/norm/internal/sqlutil"
)

// Repository defines generic CRUD operations for type T
type Repository[T any] interface {
	Create(ctx context.Context, entity *T) error
	CreateBatch(ctx context.Context, entities []*T) error
	GetByID(ctx context.Context, id any) (*T, error)
	Update(ctx context.Context, entity *T) error
	UpdatePartial(ctx context.Context, id any, fields map[string]any) error
	Delete(ctx context.Context, id any) error
	SoftDelete(ctx context.Context, id any) error
	SoftDeleteAll(ctx context.Context) (int64, error)
	Restore(ctx context.Context, id any) error
	PurgeTrashed(ctx context.Context) (int64, error)
	Find(ctx context.Context, conditions ...Condition) ([]*T, error)
	FindOne(ctx context.Context, conditions ...Condition) (*T, error)
	Count(ctx context.Context, conditions ...Condition) (int64, error)
	Exists(ctx context.Context, conditions ...Condition) (bool, error)
	WithTrashed() Repository[T]
	OnlyTrashed() Repository[T]
	FindPage(ctx context.Context, page PageRequest, conditions ...Condition) (Page[T], error)
	CreateCopyFrom(ctx context.Context, entities []*T, columns ...string) (int64, error)
	Upsert(ctx context.Context, entity *T, conflictCols []string, updateCols []string) error
}

// repo implements Repository on the executor it is bound to
type repo[T any] struct {
	kn   *KintsNorm
	exec dbExecuter
	mode qbSoftDeleteMode
}

// NewRepository creates a new generic repository
func NewRepository[T any](kn *KintsNorm) Repository[T] {
	return &repo[T]{kn: kn, exec: kn.executer()}
}

// NewRepositoryWithExecutor creates a repository bound to a specific executor (pool or tx)
func NewRepositoryWithExecutor[T any](kn *KintsNorm, exec dbExecuter) Repository[T] {
	return &repo[T]{kn: kn, exec: exec}
}

func (r *repo[T]) WithTrashed() Repository[T] { nr := *r; nr.mode = qbSoftModeWithTrashed; return &nr }
func (r *repo[T]) OnlyTrashed() Repository[T] { nr := *r; nr.mode = qbSoftModeOnlyTrashed; return &nr }

// audit emits an audit entry if a global audit hook is registered
func (r *repo[T]) audit(ctx context.Context, action AuditAction, entityID any, entity any, query string, err error) {
	if r.kn == nil || r.kn.auditHook == nil {
		return
	}
	table, _ := core.TableName(reflect.TypeFor[T]())
	r.kn.auditHook.OnAudit(ctx, AuditEntry{
		Action:   action,
		Table:    table,
		EntityID: entityID,
		Entity:   entity,
		Query:    query,
		Err:      err,
	})
}

// auditInsert is audit for an entity that was inserted. Its key is only known if that succeeded.
func (r *repo[T]) auditInsert(ctx context.Context, action AuditAction, v reflect.Value, entity any, query string, err error) {
	if r.kn == nil || r.kn.auditHook == nil {
		return // CreateBatch gets here for every row
	}
	var id any
	m := core.StructMapper(v.Type())
	isSet := func(key core.Field) bool { return !v.FieldByIndex(key.Index).IsZero() }
	if err == nil && slices.ContainsFunc(m.PrimaryKeys, isSet) {
		id = entityKey(m, v).id
	}
	r.audit(ctx, action, id, entity, query, err)
}

func (r *repo[T]) tableName() string { return tableName(reflect.TypeFor[T]()) }

// model returns the mapping of T. Every operation starts with it, because T can be any type.
func (r *repo[T]) model() (*core.StructMapping, error) {
	t := reflect.TypeFor[T]()
	if core.Deref(t).Kind() != reflect.Struct {
		return nil, &ORMError{Code: ErrCodeValidation, Message: fmt.Sprintf("repository model must be a struct, not %s", t)}
	}
	return core.StructMapper(t), nil
}

// softDeleteModel is model for the operations that need a deleted_at column
func (r *repo[T]) softDeleteModel(operation string) (*core.StructMapping, error) {
	m, err := r.model()
	if err == nil && !m.HasSoftDelete {
		err = &ORMError{Code: ErrCodeValidation, Message: operation + " not supported: missing deleted_at column"}
	}
	return m, err
}

// query starts a builder on the repository's own executor, so reads stay inside a bound transaction
func (r *repo[T]) query(conditions ...Condition) (*QueryBuilder, error) {
	m, err := r.model()
	if err != nil {
		return nil, err
	}
	qb := &QueryBuilder{kn: r.kn, exec: r.exec, table: r.tableName(), modelHasSoftDelete: m.HasSoftDelete, qbSoftMode: r.mode}
	for _, c := range conditions {
		qb.WhereCond(c)
	}
	return qb, nil
}

// run executes a statement that returns no rows
func (r *repo[T]) run(ctx context.Context, query string, args []any) (int64, error) {
	return statement{kn: r.kn, query: query, args: args}.exec(ctx, r.exec)
}

// write runs a statement and audits its outcome
func (r *repo[T]) write(ctx context.Context, action AuditAction, query string) (int64, error) {
	n, err := r.run(ctx, query, nil)
	r.audit(ctx, action, nil, nil, query, err)
	return n, err
}

// writeByKey is write for a statement that changes the row with a key: before, the table, after and the
// WHERE clause of the key. It is an error if there is no such row.
func (r *repo[T]) writeByKey(ctx context.Context, action AuditAction, key rowKey, before, after string, args []any) error {
	table := r.tableName()
	var sb strings.Builder
	sb.Grow(len(before) + len(table) + len(after) + keySize*len(key.columns))
	sb.WriteString(before)
	sb.WriteString(table)
	sb.WriteString(after)
	args = key.write(&sb, args)
	query := sb.String()
	n, err := r.run(ctx, query, args)
	if err == nil && n == 0 {
		err = errNotFound()
	}
	r.audit(ctx, action, key.id, nil, query, err)
	return err
}

func errNotFound() error { return &ORMError{Code: ErrCodeNotFound, Message: "not found"} }

// Create inserts an entity and sets the fields that the database filled in: an auto_increment key,
// and default: fields that were zero.
func (r *repo[T]) Create(ctx context.Context, entity *T) error {
	v, err := structValue(entity)
	if err != nil {
		return err
	}
	// model hook: BeforeCreate
	if bc, ok := any(entity).(BeforeCreate); ok {
		if err := bc.BeforeCreate(ctx); err != nil {
			return err
		}
	}
	columns := insertColumnsOf(v, false)
	insert := statement{kn: r.kn, query: r.insertSQL(columns, 1, nil), args: columns.args(v)}
	err = r.retry(ctx, func() error { return r.insert(ctx, insert, v, columns) })
	r.auditInsert(ctx, AuditActionCreate, v, entity, insert.query, err)
	if err != nil {
		return err
	}
	// model hook: AfterCreate
	if ac, ok := any(entity).(AfterCreate); ok {
		return ac.AfterCreate(ctx)
	}
	return nil
}

// retry repeats fn on transient errors. In a transaction it runs fn once: after an error Postgres
// refuses every further statement, so a second attempt would only hide the first error.
func (r *repo[T]) retry(ctx context.Context, fn func() error) error {
	if _, inTx := target(r.exec, false).(pgx.Tx); inTx {
		return fn()
	}
	return r.kn.withRetry(ctx, fn)
}

// onConflict says what an INSERT does with a row that exists: it updates columns of it
type onConflict struct {
	mapping          *core.StructMapping
	columns, updates []string
}

// insertSQL builds the INSERT of a number of rows
func (r *repo[T]) insertSQL(columns insertColumns, rows int, conflict *onConflict) string {
	table := r.tableName()
	var sb strings.Builder
	size := 64 + len(table)
	for _, f := range columns.written {
		size += len(f.Quoted) + len(", ") + rows*len("$1234, ")
	}
	for _, f := range columns.filled {
		size += len(f.Quoted) + len(", ")
	}
	sb.Grow(size)
	sb.WriteString("INSERT INTO ")
	sb.WriteString(table)
	if len(columns.written) == 0 {
		sb.WriteString(" DEFAULT VALUES")
	} else {
		sb.WriteString(" (")
		writeColumns(&sb, columns.written)
		sb.WriteString(") VALUES ")
		n := 0
		for row := range rows {
			if row > 0 {
				sb.WriteString(", ")
			}
			for c := range columns.written {
				if n++; c == 0 {
					sb.WriteByte('(')
				} else {
					sb.WriteString(", ")
				}
				sqlutil.WritePlaceholder(&sb, n)
			}
			sb.WriteByte(')')
		}
	}
	if conflict != nil {
		conflict.write(&sb)
	}
	if len(columns.filled) > 0 {
		sb.WriteString(" RETURNING ")
		writeColumns(&sb, columns.filled)
	}
	return sb.String()
}

func writeColumns(sb *strings.Builder, fields []*core.Field) {
	for i, f := range fields {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(f.Quoted)
	}
}

func (c *onConflict) write(sb *strings.Builder) {
	sb.WriteString(" ON CONFLICT (")
	for i, column := range c.columns {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(c.mapping.Quote(column))
	}
	sb.WriteString(") DO UPDATE SET ")
	for i, column := range c.updates {
		if i > 0 {
			sb.WriteString(", ")
		}
		quoted := c.mapping.Quote(column)
		sb.WriteString(quoted)
		sb.WriteString(" = EXCLUDED.")
		sb.WriteString(quoted)
	}
}

// insert runs the INSERT of one row and sets the fields of v that the database filled in
func (r *repo[T]) insert(ctx context.Context, s statement, v reflect.Value, columns insertColumns) error {
	if len(columns.filled) == 0 {
		_, err := s.exec(ctx, r.exec)
		return err
	}
	scanner := structScanner{row: v}
	_, err := s.rows(ctx, r.exec.Query, 1, scanner.scan)
	return err
}

// CreateBatch inserts all entities or none and sets their fields like Create. It runs in a
// transaction, which is a savepoint on a tx-bound repository. All BeforeCreate hooks run before the
// first insert, all AfterCreate hooks after the last one.
func (r *repo[T]) CreateBatch(ctx context.Context, entities []*T) error {
	if len(entities) == 0 {
		return nil
	}
	begin, ok := target(r.exec, false).(txBeginner)
	if !ok {
		// Fallback: sequential creates when the executor cannot open a transaction
		for _, e := range entities {
			if err := r.Create(ctx, e); err != nil {
				return err
			}
		}
		return nil
	}
	values := make([]reflect.Value, len(entities))
	for i, e := range entities {
		v, err := structValue(e)
		if err != nil {
			return err
		}
		values[i] = v
	}
	for _, e := range entities {
		if bc, ok := any(e).(BeforeCreate); ok {
			if err := bc.BeforeCreate(ctx); err != nil {
				return err
			}
		}
	}
	inserts := r.batchInserts(values)
	err := r.sendInserts(ctx, begin, inserts, entities)
	for _, insert := range inserts {
		for i := insert.from; i < insert.to; i++ {
			r.auditInsert(ctx, AuditActionCreate, values[i], entities[i], insert.query, err)
		}
	}
	return err
}

// batchInsert is the INSERT of the entities from..to-1
type batchInsert struct {
	statement
	from, to int
	values   []reflect.Value
	columns  insertColumns
}

// batchInserts writes as many neighbours with the same columns as possible in one statement. The
// number of rows is a power of two, so that batches of any length share few prepared statements.
func (r *repo[T]) batchInserts(values []reflect.Value) []batchInsert {
	const maxRows, maxArgs = 128, 65535
	var inserts []batchInsert
	var columns insertColumns
	var query string // for size rows with these columns
	for from, same, size := 0, 0, 0; from < len(values); from += size {
		if from == same { // the first row with other columns
			columns, size = insertColumnsOf(values[from], false), 0
			for same++; same < len(values) && columns.fit(values[same]); same++ {
			}
		}
		rows := 1 // DEFAULT VALUES is always a single row
		for n := len(columns.written); n > 0 && rows*2 <= min(maxRows, same-from, maxArgs/n); {
			rows *= 2
		}
		if rows != size {
			size, query = rows, r.insertSQL(columns, rows, nil)
		}
		written := values[from : from+size]
		inserts = append(inserts, batchInsert{
			kn: r.kn, query: query, args: columns.args(written...),
			from: from, to: from + size, values: written, columns: columns,
		})
	}
	return inserts
}

// sendInserts runs the inserts of a batch and the AfterCreate hooks in a transaction
func (r *repo[T]) sendInserts(ctx context.Context, begin txBeginner, inserts []batchInsert, entities []*T) error {
	tx, err := begin.Begin(ctx)
	if err != nil {
		return wrapPgError(err, "BEGIN", nil)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // does nothing after the commit
	statements := make([]statement, len(inserts))
	for i, insert := range inserts {
		statements[i] = insert.statement
	}
	if err := sendBatch(ctx, tx, statements, func(i int, results pgx.BatchResults) error { return inserts[i].read(ctx, results) }); err != nil {
		return err
	}
	for _, e := range entities {
		if ac, ok := any(e).(AfterCreate); ok {
			if err := ac.AfterCreate(ctx); err != nil {
				return err
			}
		}
	}
	return wrapPgError(tx.Commit(ctx), "COMMIT", nil)
}

// read takes the result of an insert and sets what the database filled in. Postgres returns the rows
// in the order of VALUES. If a trigger or rule left some out, none can be assigned for sure, and the
// fields stay zero.
func (b batchInsert) read(ctx context.Context, results pgx.BatchResults) error {
	next := 0
	var scanner structScanner
	n, err := b.rows(ctx, queryOf(results), 0, func(rows pgx.Rows) error {
		if next == len(b.values) {
			return errors.New("insert returned more rows than it was given")
		}
		scanner.into(b.values[next])
		next++
		return scanner.scan(rows)
	})
	if err == nil && n < len(b.values) {
		for _, v := range b.values {
			for _, f := range b.columns.filled {
				v.FieldByIndex(f.Index).SetZero()
			}
		}
	}
	return err
}

// rowKey selects a row by its primary key
type rowKey struct {
	id      any // what users see: the value, or a map by column for a composite key
	columns []core.Field
}

// keySize is roughly how much SQL write adds for each column of a key
const keySize = 32

// idColumn is the key of a model without one. The table may have it even if the model does not.
var idColumn = []core.Field{{Column: "id", Quoted: `"id"`}}

// keyOf returns the key that the id given to a method stands for
func keyOf(m *core.StructMapping, id any) (rowKey, error) {
	key := rowKey{id, m.PrimaryKeys}
	switch len(key.columns) {
	case 0:
		key.columns = idColumn
		return key, nil
	case 1:
		return key, nil
	}
	values, _ := id.(map[string]any)
	names := make([]string, len(key.columns))
	complete := len(values) == len(key.columns)
	for i, pk := range key.columns {
		names[i] = pk.Column
		_, given := values[pk.Column]
		complete = complete && given
	}
	if !complete {
		return key, &ORMError{Code: ErrCodeValidation, Message: fmt.Sprintf("the id of a composite key must be a map[string]any with exactly the columns %s", strings.Join(names, ", "))}
	}
	return key, nil
}

// entityKey returns the key of an entity whose model has one
func entityKey(m *core.StructMapping, v reflect.Value) rowKey {
	if len(m.PrimaryKeys) == 1 {
		return rowKey{fieldValue(v, &m.PrimaryKeys[0]), m.PrimaryKeys}
	}
	id := map[string]any{}
	for i := range m.PrimaryKeys {
		id[m.PrimaryKeys[i].Column] = fieldValue(v, &m.PrimaryKeys[i])
	}
	return rowKey{id, m.PrimaryKeys}
}

// write adds the WHERE clause of the key to a statement and the values of the key to its args
func (k rowKey) write(sb *strings.Builder, args []any) []any {
	for i := range k.columns {
		column, value := &k.columns[i], k.id
		if len(k.columns) > 1 {
			value = k.id.(map[string]any)[column.Column]
		}
		if i == 0 {
			sb.WriteString(" WHERE ")
		} else {
			sb.WriteString(" AND ")
		}
		args = append(args, value)
		sb.WriteString(column.Quoted)
		sb.WriteString(" = ")
		sqlutil.WritePlaceholder(sb, len(args))
	}
	return args
}

// GetByID returns the row with an id. Like in all methods that take an id, it is a map[string]any
// with the value of each key column if the model has a composite key.
func (r *repo[T]) GetByID(ctx context.Context, id any) (*T, error) {
	m, err := r.model()
	if err != nil {
		return nil, err
	}
	key, err := keyOf(m, id)
	if err != nil {
		return nil, err
	}
	table := r.tableName()
	var sb strings.Builder
	sb.Grow(64 + len(table) + keySize*len(key.columns))
	sb.WriteString("SELECT * FROM ")
	sb.WriteString(table)
	args := key.write(&sb, make([]any, 0, len(key.columns)))
	if c := r.mode.condition(); m.HasSoftDelete && c != "" {
		sb.WriteString(" AND ")
		sb.WriteString(c)
	}
	sb.WriteString(" LIMIT 1")
	return r.one(ctx, statement{kn: r.kn, query: sb.String(), args: args})
}

// one returns the first row of a statement. It reads it right into the entity.
func (r *repo[T]) one(ctx context.Context, s statement) (*T, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	entity := new(T)
	v := reflect.ValueOf(entity).Elem()
	for v.Kind() == reflect.Pointer { // T may be a pointer, too
		v.Set(reflect.New(v.Type().Elem()))
		v = v.Elem()
	}
	scanner := structScanner{row: v}
	n, err := s.rows(ctx, r.exec.Query, 1, scanner.scan)
	if err == nil && n == 0 {
		err = errNotFound()
	}
	if err != nil {
		return nil, err
	}
	return entity, nil
}

// Update writes all fields of an entity to its row. If the model has a version column, it returns an
// error when the row has another version than the entity, and otherwise increments both.
func (r *repo[T]) Update(ctx context.Context, entity *T) error {
	v, err := structValue(entity)
	if err != nil {
		return err
	}
	// model hook: BeforeUpdate
	if bu, ok := any(entity).(BeforeUpdate); ok {
		if err := bu.BeforeUpdate(ctx); err != nil {
			return err
		}
	}
	m := core.StructMapper(v.Type())
	if len(m.PrimaryKeys) == 0 {
		return &ORMError{Code: ErrCodeValidation, Message: "no primary key"}
	}

	key, table := entityKey(m, v), r.tableName()
	var sb strings.Builder
	sb.Grow(64 + len(table) + assignmentSize*len(m.Fields) + keySize*len(key.columns))
	args := make([]any, 0, len(m.Fields)+1)
	bind := func(f *core.Field) {
		args = append(args, fieldValue(v, f))
		sb.WriteString(f.Quoted)
		sb.WriteString(" = ")
		sqlutil.WritePlaceholder(&sb, len(args))
	}
	isKey := func(f *core.Field) bool {
		return slices.ContainsFunc(m.PrimaryKeys, func(pk core.Field) bool { return pk.Column == f.Column })
	}
	sb.WriteString("UPDATE ")
	sb.WriteString(table)
	separator := " SET "
	for i := range m.Fields {
		f := &m.Fields[i]
		if isKey(f) {
			continue
		}
		sb.WriteString(separator)
		separator = ", "
		if !writeComputed(&sb, m, f) {
			bind(f)
		}
	}
	args = key.write(&sb, args)
	version, versioned := m.FieldsByColumn[strings.ToLower(m.VersionColumn)]
	if versioned { // optimistic locking: only match the version the entity was loaded with
		sb.WriteString(" AND ")
		bind(&version)
	}
	query := sb.String()
	affected, err := r.run(ctx, query, args)
	if err == nil && affected == 0 {
		err = errNotFound()
		if versioned {
			err = &ORMError{Code: ErrCodeTransaction, Message: "optimistic lock conflict"}
		}
	}
	if err == nil && versioned {
		increment(v.FieldByIndex(version.Index))
	}
	r.audit(ctx, AuditActionUpdate, key.id, entity, query, err)
	if err != nil {
		return err
	}
	// model hook: AfterUpdate
	if au, ok := any(entity).(AfterUpdate); ok {
		return au.AfterUpdate(ctx)
	}
	return nil
}

// assignmentSize is roughly how much SQL it takes to set one column
const assignmentSize = 24

// writeComputed writes the assignment of a column that an UPDATE does not take from the entity: the
// version and on_update:now() columns. It returns false for all others.
func writeComputed(sb *strings.Builder, m *core.StructMapping, f *core.Field) bool {
	switch {
	case f.Column == m.VersionColumn: // optimistic locking
		sb.WriteString(f.Quoted)
		sb.WriteString(" = ")
		sb.WriteString(f.Quoted)
		sb.WriteString(" + 1")
	case f.OnUpdateNow:
		sb.WriteString(f.Quoted)
		sb.WriteString(" = NOW()")
	default:
		return false
	}
	return true
}

// increment adds 1 to an integer field
func increment(field reflect.Value) {
	for field.Kind() == reflect.Pointer { // not nil, because a NULL version matches no row
		field = field.Elem()
	}
	switch {
	case field.CanInt():
		field.SetInt(field.Int() + 1)
	case field.CanUint():
		field.SetUint(field.Uint() + 1)
	}
}

// UpdatePartial sets the given columns. Like Update it also sets on_update:now() columns and
// increments the version, so that an Update of an entity loaded earlier reports a conflict.
func (r *repo[T]) UpdatePartial(ctx context.Context, id any, fields map[string]any) error {
	m, err := r.model()
	if err != nil {
		return err
	}
	key, err := keyOf(m, id)
	if err != nil {
		return err
	}
	columns := make([]string, 0, len(fields))
	for column := range fields {
		columns = append(columns, column)
	}
	slices.Sort(columns) // same order, same prepared statement
	var sb strings.Builder
	sb.Grow(assignmentSize * (len(fields) + 2))
	args := make([]any, 0, len(fields)+len(key.columns))
	separator := " SET "
	for _, column := range columns {
		args = append(args, fields[column])
		sb.WriteString(separator)
		separator = ", "
		sb.WriteString(m.Quote(column))
		sb.WriteString(" = ")
		sqlutil.WritePlaceholder(&sb, len(args))
	}
	for i := range m.Fields {
		f := &m.Fields[i]
		isVersion := f.Column == m.VersionColumn
		if !isVersion && !f.OnUpdateNow || isVersion && len(fields) == 0 ||
			slices.ContainsFunc(columns, func(given string) bool { return strings.EqualFold(given, f.Column) }) {
			continue
		}
		sb.WriteString(separator)
		separator = ", "
		writeComputed(&sb, m, f)
	}
	if sb.Len() == 0 {
		return nil
	}
	return r.writeByKey(ctx, AuditActionUpdate, key, "UPDATE ", sb.String(), args)
}

// hookModel returns the zero-value model that hooks taking an id run on. Without such a hook it is nil,
// which implements neither of them.
func hookModel[T, Before, After any]() any {
	model := any((*T)(nil))
	_, before := model.(Before)
	_, after := model.(After)
	if before || after {
		return any(new(T))
	}
	return nil
}

func (r *repo[T]) Delete(ctx context.Context, id any) error {
	m, err := r.model()
	if err != nil {
		return err
	}
	key, err := keyOf(m, id)
	if err != nil {
		return err
	}
	model := hookModel[T, BeforeDelete, AfterDelete]()
	if bd, ok := model.(BeforeDelete); ok {
		if err := bd.BeforeDelete(ctx, id); err != nil {
			return err
		}
	}
	if err := r.writeByKey(ctx, AuditActionDelete, key, "DELETE FROM ", "", nil); err != nil {
		return err
	}
	if ad, ok := model.(AfterDelete); ok {
		return ad.AfterDelete(ctx, id)
	}
	return nil
}

func (r *repo[T]) SoftDelete(ctx context.Context, id any) error {
	m, err := r.softDeleteModel("soft delete")
	if err != nil {
		return err
	}
	key, err := keyOf(m, id)
	if err != nil {
		return err
	}
	model := hookModel[T, BeforeSoftDelete, AfterSoftDelete]()
	if bsd, ok := model.(BeforeSoftDelete); ok {
		if err := bsd.BeforeSoftDelete(ctx, id); err != nil {
			return err
		}
	}
	if err := r.writeByKey(ctx, AuditActionSoftDelete, key, "UPDATE ", " SET deleted_at = NOW()", nil); err != nil {
		return err
	}
	if asd, ok := model.(AfterSoftDelete); ok {
		return asd.AfterSoftDelete(ctx, id)
	}
	return nil
}

func (r *repo[T]) SoftDeleteAll(ctx context.Context) (int64, error) {
	if _, err := r.softDeleteModel("soft delete"); err != nil {
		return 0, err
	}
	query := fmt.Sprintf("UPDATE %s SET deleted_at = NOW() WHERE deleted_at IS NULL", r.tableName())
	return r.write(ctx, AuditActionSoftDelete, query)
}

func (r *repo[T]) Restore(ctx context.Context, id any) error {
	m, err := r.softDeleteModel("restore")
	if err != nil {
		return err
	}
	key, err := keyOf(m, id)
	if err != nil {
		return err
	}
	model := hookModel[T, BeforeRestore, AfterRestore]()
	if br, ok := model.(BeforeRestore); ok {
		if err := br.BeforeRestore(ctx, id); err != nil {
			return err
		}
	}
	if err := r.writeByKey(ctx, AuditActionRestore, key, "UPDATE ", " SET deleted_at = NULL", nil); err != nil {
		return err
	}
	if ar, ok := model.(AfterRestore); ok {
		return ar.AfterRestore(ctx, id)
	}
	return nil
}

func (r *repo[T]) PurgeTrashed(ctx context.Context) (int64, error) {
	if _, err := r.softDeleteModel("purge"); err != nil {
		return 0, err
	}
	model := hookModel[T, BeforePurgeTrashed, AfterPurgeTrashed]()
	if bp, ok := model.(BeforePurgeTrashed); ok {
		if err := bp.BeforePurgeTrashed(ctx); err != nil {
			return 0, err
		}
	}
	query := fmt.Sprintf("DELETE FROM %s WHERE deleted_at IS NOT NULL", r.tableName())
	affected, err := r.write(ctx, AuditActionPurge, query)
	if err != nil {
		return 0, err
	}
	if ap, ok := model.(AfterPurgeTrashed); ok {
		if err := ap.AfterPurgeTrashed(ctx, affected); err != nil {
			return 0, err
		}
	}
	return affected, nil
}

func (r *repo[T]) Find(ctx context.Context, conditions ...Condition) ([]*T, error) {
	qb, err := r.query(conditions...)
	if err != nil {
		return nil, err
	}
	return r.fetch(ctx, qb)
}

// fetch scans into values, which share their memory, and returns pointers to them
func (r *repo[T]) fetch(ctx context.Context, qb *QueryBuilder) ([]*T, error) {
	var rows []T
	if err := qb.Find(ctx, &rows); err != nil || len(rows) == 0 {
		return nil, err
	}
	return pointers(rows), nil
}

func pointers[T any](values []T) []*T {
	out := make([]*T, len(values))
	for i := range values {
		out[i] = &values[i]
	}
	return out
}

func (r *repo[T]) FindOne(ctx context.Context, conditions ...Condition) (*T, error) {
	qb, err := r.query(conditions...)
	if err != nil {
		return nil, err
	}
	query, args := qb.Limit(1).buildSelect()
	if qb.err != nil {
		return nil, qb.err
	}
	return r.one(ctx, qb.statement(query, args))
}

func (r *repo[T]) Count(ctx context.Context, conditions ...Condition) (int64, error) {
	qb, err := r.query(conditions...)
	if err != nil {
		return 0, err
	}
	var n int64
	_, err = qb.Select("COUNT(*)").read(ctx, 1, func(rows pgx.Rows) error { return rows.Scan(&n) })
	return n, err
}

func (r *repo[T]) Exists(ctx context.Context, conditions ...Condition) (bool, error) {
	qb, err := r.query(conditions...)
	if err != nil {
		return false, err
	}
	n, err := qb.Select("1").Limit(1).read(ctx, 1, func(pgx.Rows) error { return nil })
	return n > 0, err
}

// PageRequest describes pagination and ordering
type PageRequest struct {
	Limit   int
	Offset  int
	OrderBy string // e.g., "id ASC" or "created_at DESC"
}

// Page represents a paginated result
type Page[T any] struct {
	Items  []*T
	Total  int64
	Limit  int
	Offset int
}

// FindPage returns a page of results and total count with the same filters, in one round trip
func (r *repo[T]) FindPage(ctx context.Context, page PageRequest, conditions ...Condition) (Page[T], error) {
	items, err := r.query(conditions...)
	if err != nil {
		return Page[T]{}, err
	}
	count := *items // the same filters
	result := Page[T]{Limit: page.Limit, Offset: page.Offset}
	var rows []T
	appendRow, err := rowAppender(&rows, page.Limit)
	if err != nil {
		return Page[T]{}, err
	}
	if err := findTogether(ctx,
		find{count.Select("COUNT(*)"), func(rows pgx.Rows) error { return rows.Scan(&result.Total) }},
		find{items.OrderBy(page.OrderBy).Limit(page.Limit).Offset(page.Offset), appendRow},
	); err != nil {
		return Page[T]{}, err
	}
	result.Items = pointers(rows)
	return result, nil
}

// CreateCopyFrom performs bulk insert using pgx CopyFrom for high-throughput writes.
// columns must be provided in db column names order.
func (r *repo[T]) CreateCopyFrom(ctx context.Context, entities []*T, columns ...string) (int64, error) {
	m, err := r.model()
	if err != nil {
		return 0, err
	}
	fields := make([]core.Field, len(columns))
	for i, column := range columns {
		f, ok := m.FieldsByColumn[strings.ToLower(column)]
		if !ok {
			return 0, &ORMError{Code: ErrCodeInvalidColumn, Message: fmt.Sprintf("unknown column: %s", column)}
		}
		fields[i] = f
	}
	values := make([]reflect.Value, len(entities))
	for i, e := range entities {
		if values[i], err = structValue(e); err != nil {
			return 0, err
		}
	}
	row := make([]any, len(fields)) // pgx is done with a row before it asks for the next one
	rows := pgx.CopyFromSlice(len(values), func(i int) ([]any, error) {
		for c := range fields {
			row[c] = fieldValue(values[i], &fields[c])
		}
		return row, nil
	})
	copier, ok := target(r.exec, false).(copier)
	if !ok {
		return 0, &ORMError{Code: ErrCodeValidation, Message: "executor does not support COPY"}
	}
	table, _ := core.TableName(reflect.TypeFor[T]())
	query := fmt.Sprintf("COPY %s (%s) FROM STDIN", r.tableName(), strings.Join(quoteIdentifiers(columns), ", "))
	started := time.Now()
	n, err := copier.CopyFrom(ctx, pgx.Identifier{table}, columns, rows)
	statement{kn: r.kn, query: query}.observe(ctx, "exec", started, err)
	err = wrapPgError(err, query, nil)
	r.audit(ctx, AuditActionCreate, nil, nil, query, err)
	return n, err
}

// Upsert performs INSERT ... ON CONFLICT (...) DO UPDATE SET col = EXCLUDED.col for given columns. Like
// Create it sets the fields that the insert left to the database, to those of the existing row on a
// conflict.
func (r *repo[T]) Upsert(ctx context.Context, entity *T, conflictCols []string, updateCols []string) error {
	v, err := structValue(entity)
	if err != nil {
		return err
	}
	// model hook: BeforeUpsert
	if bu, ok := any(entity).(BeforeUpsert); ok {
		if err := bu.BeforeUpsert(ctx); err != nil {
			return err
		}
	}
	// columns the caller names are written even when zero; the rest fall back to their DB default
	columns := insertColumnsOf(v, false, slices.Concat(conflictCols, updateCols)...)
	conflict := onConflict{core.StructMapper(v.Type()), conflictCols, updateCols}
	insert := statement{kn: r.kn, query: r.insertSQL(columns, 1, &conflict), args: columns.args(v)}
	err = r.insert(ctx, insert, v, columns)
	r.auditInsert(ctx, AuditActionUpsert, v, entity, insert.query, err)
	if err != nil {
		return err
	}
	// model hook: AfterUpsert
	if au, ok := any(entity).(AfterUpsert); ok {
		return au.AfterUpsert(ctx)
	}
	return nil
}
