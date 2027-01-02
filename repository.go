package norm

import (
	"context"
	"errors"
	"fmt"
	"maps"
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

// writeByKey is write for a statement that changes the row with a key, whose WHERE clause it adds. It
// is an error if there is no such row.
func (r *repo[T]) writeByKey(ctx context.Context, action AuditAction, key rowKey, query string, args ...any) error {
	where, args := key.where(args)
	query += where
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
	row := insertFields(v, false)
	insert := r.insertSQL("", row)
	err = r.retry(ctx, func() error { return r.insert(ctx, insert, v, row) })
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

// insertSQL builds the INSERT of rows that have the same columns. onConflict may hold more SQL.
func (r *repo[T]) insertSQL(onConflict string, rows ...insertRow) statement {
	columns, filled := rows[0].columns, rows[0].filled
	args := make([]any, 0, len(rows)*len(columns))
	var sb strings.Builder
	sb.WriteString("INSERT INTO " + r.tableName())
	if len(columns) == 0 {
		sb.WriteString(" DEFAULT VALUES")
	} else {
		sb.WriteString(" (" + strings.Join(quoteIdentifiers(columns), ", ") + ") VALUES ")
		n := 0
		for i, row := range rows {
			args = append(args, row.args...)
			if i > 0 {
				sb.WriteString(", ")
			}
			for c := range columns {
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
	sb.WriteString(onConflict)
	if len(filled) > 0 {
		sb.WriteString(" RETURNING " + strings.Join(quoteIdentifiers(filled), ", "))
	}
	return statement{kn: r.kn, query: sb.String(), args: args}
}

// insert runs the INSERT of one row and sets the fields of v that the database filled in
func (r *repo[T]) insert(ctx context.Context, s statement, v reflect.Value, row insertRow) error {
	if len(row.filled) == 0 {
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
	filled   []string
}

// batchInserts writes as many neighbours with the same columns as possible in one statement. The
// number of rows is a power of two, so that batches of any length share few prepared statements.
func (r *repo[T]) batchInserts(values []reflect.Value) []batchInsert {
	const maxRows, maxArgs = 128, 65535
	rows := make([]insertRow, len(values))
	for i, v := range values {
		rows[i] = insertFields(v, false)
	}
	var inserts []batchInsert
	for from, same := 0, 0; from < len(rows); {
		columns := rows[from].columns
		for same = max(same, from+1); same < len(rows) && slices.Equal(rows[same].columns, columns); same++ {
		}
		size := 1 // DEFAULT VALUES is always a single row
		for len(columns) > 0 && size*2 <= min(maxRows, same-from, maxArgs/len(columns)) {
			size *= 2
		}
		to := from + size
		inserts = append(inserts, batchInsert{
			statement: r.insertSQL("", rows[from:to]...), from: from, to: to, values: values[from:to], filled: rows[from].filled,
		})
		from = to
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
	n, err := b.rows(ctx, queryOf(results), 0, func(rows pgx.Rows) error {
		if next == len(b.values) {
			return errors.New("insert returned more rows than it was given")
		}
		scanner := structScanner{row: b.values[next]}
		next++
		return scanner.scan(rows)
	})
	if err == nil && n < len(b.values) && len(b.filled) > 0 {
		for _, v := range b.values {
			for _, column := range b.filled {
				v.FieldByIndex(core.StructMapper(v.Type()).FieldsByColumn[strings.ToLower(column)].Index).SetZero()
			}
		}
	}
	return err
}

// rowKey selects a row by its primary key
type rowKey struct {
	id      any // what users see: the value, or a map by column for a composite key
	columns []string
	values  []any
}

// keyOf returns the key that the id given to a method stands for. Without a primary key the column is
// id, which the table may have even if the model does not.
func keyOf(m *core.StructMapping, id any) (rowKey, error) {
	switch len(m.PrimaryKeys) {
	case 0:
		return rowKey{id, []string{"id"}, []any{id}}, nil
	case 1:
		return rowKey{id, []string{m.PrimaryKeys[0].Column}, []any{id}}, nil
	}
	key := rowKey{id: id}
	values, _ := id.(map[string]any)
	for _, pk := range m.PrimaryKeys {
		if value, ok := values[pk.Column]; ok {
			key.values = append(key.values, value)
		}
		key.columns = append(key.columns, pk.Column)
	}
	if len(key.values) != len(key.columns) || len(values) != len(key.columns) {
		return key, &ORMError{Code: ErrCodeValidation, Message: fmt.Sprintf("the id of a composite key must be a map[string]any with exactly the columns %s", strings.Join(key.columns, ", "))}
	}
	return key, nil
}

// entityKey returns the key of an entity
func entityKey(m *core.StructMapping, v reflect.Value) rowKey {
	if len(m.PrimaryKeys) == 1 {
		pk := m.PrimaryKeys[0]
		value := v.FieldByIndex(pk.Index).Interface()
		return rowKey{value, []string{pk.Column}, []any{value}}
	}
	id := map[string]any{}
	for _, pk := range m.PrimaryKeys {
		id[pk.Column] = v.FieldByIndex(pk.Index).Interface()
	}
	key, _ := keyOf(m, id) // has every column
	return key
}

// where returns the WHERE clause of the key, numbered after args, and args with the values of the key
func (k rowKey) where(args []any) (string, []any) {
	var sb strings.Builder
	for i, column := range k.columns {
		if i == 0 {
			sb.WriteString(" WHERE ")
		} else {
			sb.WriteString(" AND ")
		}
		sb.WriteString(quoteQualified(column) + " = ")
		sqlutil.WritePlaceholder(&sb, len(args)+i+1)
	}
	return sb.String(), slices.Concat(args, k.values)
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
	conditions := make([]Condition, len(key.columns))
	for i, column := range key.columns {
		conditions[i] = Eq(quoteQualified(column), key.values[i])
	}
	return r.FindOne(ctx, conditions...)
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

	sets := []string{}
	args := []any{}
	bind := func(f core.Field) string {
		args = append(args, v.FieldByIndex(f.Index).Interface())
		return fmt.Sprintf("%s = $%d", quoteQualified(f.Column), len(args))
	}
	isKey := func(f core.Field) bool {
		return slices.ContainsFunc(m.PrimaryKeys, func(pk core.Field) bool { return pk.Column == f.Column })
	}
	for _, f := range m.Fields {
		switch quoted := quoteQualified(f.Column); {
		case isKey(f):
		case f.Column == m.VersionColumn: // optimistic locking
			sets = append(sets, fmt.Sprintf("%s = %s + 1", quoted, quoted))
		case f.OnUpdateNow:
			sets = append(sets, quoted+" = NOW()")
		default:
			sets = append(sets, bind(f))
		}
	}
	key := entityKey(m, v)
	where, args := key.where(args)
	version, versioned := m.FieldsByColumn[strings.ToLower(m.VersionColumn)]
	if versioned { // optimistic locking: only match the version the entity was loaded with
		where += " AND " + bind(version)
	}
	query := fmt.Sprintf("UPDATE %s SET %s%s", r.tableName(), strings.Join(sets, ", "), where)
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
	sets := []string{}
	args := []any{}
	given := map[string]bool{}
	for _, col := range slices.Sorted(maps.Keys(fields)) { // same order, same prepared statement
		args = append(args, fields[col])
		sets = append(sets, fmt.Sprintf("%s = $%d", quoteQualified(col), len(args)))
		given[strings.ToLower(col)] = true
	}
	for _, f := range m.Fields {
		quoted := quoteQualified(f.Column)
		switch {
		case given[strings.ToLower(f.Column)]:
		case f.OnUpdateNow:
			sets = append(sets, quoted+" = NOW()")
		case f.Column == m.VersionColumn && len(fields) > 0:
			sets = append(sets, fmt.Sprintf("%s = %s + 1", quoted, quoted))
		}
	}
	if len(sets) == 0 {
		return nil
	}
	return r.writeByKey(ctx, AuditActionUpdate, key, fmt.Sprintf("UPDATE %s SET %s", r.tableName(), strings.Join(sets, ", ")), args...)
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
	// hooks that take an id run on a zero-value model
	model := any(new(T))
	if bd, ok := model.(BeforeDelete); ok {
		if err := bd.BeforeDelete(ctx, id); err != nil {
			return err
		}
	}
	if err := r.writeByKey(ctx, AuditActionDelete, key, "DELETE FROM "+r.tableName()); err != nil {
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
	model := any(new(T))
	if bsd, ok := model.(BeforeSoftDelete); ok {
		if err := bsd.BeforeSoftDelete(ctx, id); err != nil {
			return err
		}
	}
	if err := r.writeByKey(ctx, AuditActionSoftDelete, key, "UPDATE "+r.tableName()+" SET deleted_at = NOW()"); err != nil {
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
	model := any(new(T))
	if br, ok := model.(BeforeRestore); ok {
		if err := br.BeforeRestore(ctx, id); err != nil {
			return err
		}
	}
	if err := r.writeByKey(ctx, AuditActionRestore, key, "UPDATE "+r.tableName()+" SET deleted_at = NULL"); err != nil {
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
	model := any(new(T))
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
	rows, err := r.fetch(ctx, qb.Limit(1))
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, errNotFound()
	}
	return rows[0], nil
}

func (r *repo[T]) Count(ctx context.Context, conditions ...Condition) (int64, error) {
	qb, err := r.query(conditions...)
	if err != nil {
		return 0, err
	}
	var rows []struct{ Count int64 }
	if err := qb.Select("COUNT(*)").Find(ctx, &rows); err != nil || len(rows) == 0 {
		return 0, err
	}
	return rows[0].Count, nil
}

func (r *repo[T]) Exists(ctx context.Context, conditions ...Condition) (bool, error) {
	qb, err := r.query(conditions...)
	if err != nil {
		return false, err
	}
	var rows []map[string]any
	err = qb.Select("1").Limit(1).Find(ctx, &rows)
	return len(rows) > 0, err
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
	count, err := r.query(conditions...)
	if err != nil {
		return Page[T]{}, err
	}
	items, err := r.query(conditions...)
	if err != nil {
		return Page[T]{}, err
	}
	var total []struct{ Count int64 }
	var rows []T
	if err := findTogether(ctx,
		find{count.Select("COUNT(*)"), &total},
		find{items.OrderBy(page.OrderBy).Limit(page.Limit).Offset(page.Offset), &rows},
	); err != nil {
		return Page[T]{}, err
	}
	result := Page[T]{Items: pointers(rows), Limit: page.Limit, Offset: page.Offset}
	if len(total) > 0 {
		result.Total = total[0].Count
	}
	return result, nil
}

// CreateCopyFrom performs bulk insert using pgx CopyFrom for high-throughput writes.
// columns must be provided in db column names order.
func (r *repo[T]) CreateCopyFrom(ctx context.Context, entities []*T, columns ...string) (int64, error) {
	if _, err := r.model(); err != nil {
		return 0, err
	}
	rows := make([][]any, 0, len(entities))
	for _, e := range entities {
		vals, err := r.extractValuesByColumns(e, columns)
		if err != nil {
			return 0, err
		}
		rows = append(rows, vals)
	}
	copier, ok := target(r.exec, false).(copier)
	if !ok {
		return 0, &ORMError{Code: ErrCodeValidation, Message: "executor does not support COPY"}
	}
	table, _ := core.TableName(reflect.TypeFor[T]())
	query := fmt.Sprintf("COPY %s (%s) FROM STDIN", r.tableName(), strings.Join(quoteIdentifiers(columns), ", "))
	started := time.Now()
	n, err := copier.CopyFrom(ctx, pgx.Identifier{table}, columns, pgx.CopyFromRows(rows))
	statement{kn: r.kn, query: query}.observe(ctx, "exec", started, err)
	err = wrapPgError(err, query, nil)
	r.audit(ctx, AuditActionCreate, nil, nil, query, err)
	return n, err
}

func (r *repo[T]) extractValuesByColumns(entity *T, columns []string) ([]any, error) {
	v, err := structValue(entity)
	if err != nil {
		return nil, err
	}
	fields := core.StructMapper(v.Type()).FieldsByColumn
	out := make([]any, len(columns))
	for i, col := range columns {
		f, ok := fields[strings.ToLower(col)]
		if !ok {
			return nil, &ORMError{Code: ErrCodeInvalidColumn, Message: fmt.Sprintf("unknown column: %s", col)}
		}
		out[i] = v.FieldByIndex(f.Index).Interface()
	}
	return out, nil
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
	setParts := make([]string, 0, len(updateCols))
	for _, quoted := range quoteIdentifiers(updateCols) {
		setParts = append(setParts, fmt.Sprintf("%s = EXCLUDED.%s", quoted, quoted))
	}
	// columns the caller names are written even when zero; the rest fall back to their DB default
	row := insertFields(v, false, slices.Concat(conflictCols, updateCols)...)
	insert := r.insertSQL(fmt.Sprintf(" ON CONFLICT (%s) DO UPDATE SET %s", strings.Join(quoteIdentifiers(conflictCols), ", "), strings.Join(setParts, ", ")), row)
	err = r.insert(ctx, insert, v, row)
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
