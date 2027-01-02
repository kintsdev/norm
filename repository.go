package norm

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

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

// write runs a statement and audits its outcome
func (r *repo[T]) write(ctx context.Context, action AuditAction, id, entity any, query string, args ...any) (int64, error) {
	tag, err := r.exec.Exec(ctx, query, args...)
	err = wrapPgError(err, query, args)
	r.audit(ctx, action, id, entity, query, err)
	return tag.RowsAffected(), err
}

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
	query, args := r.insertSQL(v)
	err = r.retry(ctx, func() error {
		_, err := r.exec.Exec(ctx, query, args...)
		return wrapPgError(err, query, args)
	})
	r.audit(ctx, AuditActionCreate, nil, entity, query, err)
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
	if _, inTx := writeTarget(r.exec).(pgx.Tx); inTx {
		return fn()
	}
	return r.kn.withRetry(ctx, fn)
}

// insertSQL builds the INSERT of one entity; see insertFields for keep
func (r *repo[T]) insertSQL(v reflect.Value, keep ...string) (string, []any) {
	cols, args := insertFields(v, false, keep...)
	var sb strings.Builder
	fmt.Fprintf(&sb, "INSERT INTO %s (%s) VALUES (", r.tableName(), strings.Join(quoteIdentifiers(cols), ", "))
	for i := range cols {
		if i > 0 {
			sb.WriteString(", ")
		}
		sqlutil.WritePlaceholder(&sb, i+1)
	}
	sb.WriteByte(')')
	return sb.String(), args
}

// CreateBatch inserts all entities or none, in a transaction that is sent as one batch. On a
// tx-bound repository that transaction is a savepoint. All BeforeCreate hooks run before the first
// insert, all AfterCreate hooks after the last one.
func (r *repo[T]) CreateBatch(ctx context.Context, entities []*T) error {
	if len(entities) == 0 {
		return nil
	}
	target, ok := writeTarget(r.exec).(txBeginner)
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
	batch := &pgx.Batch{}
	for _, v := range values {
		query, args := r.insertSQL(v)
		batch.Queue(query, args...)
	}
	err := r.sendBatch(ctx, target, batch, entities)
	for i, e := range entities {
		r.audit(ctx, AuditActionCreate, nil, e, batch.QueuedQueries[i].SQL, err)
	}
	return err
}

// sendBatch runs the inserts of a batch and the AfterCreate hooks in a transaction
func (r *repo[T]) sendBatch(ctx context.Context, target txBeginner, batch *pgx.Batch, entities []*T) error {
	tx, err := target.Begin(ctx)
	if err != nil {
		return wrapPgError(err, "BEGIN", nil)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // does nothing after the commit
	if err := r.runBatch(ctx, tx, batch); err != nil {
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

func (r *repo[T]) runBatch(ctx context.Context, tx pgx.Tx, batch *pgx.Batch) (err error) {
	if r.kn != nil && r.kn.breaker != nil {
		if err := r.kn.breaker.before(); err != nil {
			return wrapPgError(err, "", nil)
		}
		defer func() { r.kn.breaker.done(err) }()
	}
	results := tx.SendBatch(ctx, batch)
	defer results.Close() //nolint:errcheck // Exec below reports every error
	for _, q := range batch.QueuedQueries {
		if _, err := results.Exec(); err != nil {
			return wrapPgError(err, q.SQL, q.Arguments)
		}
	}
	return nil
}

// idColumn returns the quoted column that methods taking an id compare with: the primary key, or id
// when the key has several columns
func idColumn(m *core.StructMapping) string {
	if len(m.PrimaryKeys) == 1 {
		return quoteQualified(m.PrimaryKeys[0].Column)
	}
	return quoteQualified("id")
}

func (r *repo[T]) GetByID(ctx context.Context, id any) (*T, error) {
	m, err := r.model()
	if err != nil {
		return nil, err
	}
	return r.FindOne(ctx, Eq(idColumn(m), id))
}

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
	var where []string
	for _, pk := range m.PrimaryKeys {
		where = append(where, bind(pk))
	}
	id := v.FieldByIndex(m.PrimaryKeys[0].Index).Interface()
	// optimistic locking: only match the version the entity was loaded with
	if m.VersionColumn != "" {
		where = append(where, bind(m.FieldsByColumn[strings.ToLower(m.VersionColumn)]))
	}
	query := fmt.Sprintf("UPDATE %s SET %s WHERE %s", r.tableName(), strings.Join(sets, ", "), strings.Join(where, " AND "))
	tag, err := r.exec.Exec(ctx, query, args...)
	err = wrapPgError(err, query, args)
	if err == nil && m.VersionColumn != "" && tag.RowsAffected() == 0 {
		err = &ORMError{Code: ErrCodeTransaction, Message: "optimistic lock conflict"}
	}
	r.audit(ctx, AuditActionUpdate, id, entity, query, err)
	if err != nil {
		return err
	}
	// model hook: AfterUpdate
	if au, ok := any(entity).(AfterUpdate); ok {
		return au.AfterUpdate(ctx)
	}
	return nil
}

// UpdatePartial sets the given columns. Like Update it also sets on_update:now() columns and
// increments the version, so that an Update of an entity loaded earlier reports a conflict.
func (r *repo[T]) UpdatePartial(ctx context.Context, id any, fields map[string]any) error {
	m, err := r.model()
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
	args = append(args, id)
	query := fmt.Sprintf("UPDATE %s SET %s WHERE %s = $%d", r.tableName(), strings.Join(sets, ", "), idColumn(m), len(args))
	_, err = r.write(ctx, AuditActionUpdate, id, nil, query, args...)
	return err
}

func (r *repo[T]) Delete(ctx context.Context, id any) error {
	m, err := r.model()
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
	query := fmt.Sprintf("DELETE FROM %s WHERE %s = $1", r.tableName(), idColumn(m))
	if _, err := r.write(ctx, AuditActionDelete, id, nil, query, id); err != nil {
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
	model := any(new(T))
	if bsd, ok := model.(BeforeSoftDelete); ok {
		if err := bsd.BeforeSoftDelete(ctx, id); err != nil {
			return err
		}
	}
	query := fmt.Sprintf("UPDATE %s SET deleted_at = NOW() WHERE %s = $1", r.tableName(), idColumn(m))
	if _, err := r.write(ctx, AuditActionSoftDelete, id, nil, query, id); err != nil {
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
	return r.write(ctx, AuditActionSoftDelete, nil, nil, query)
}

func (r *repo[T]) Restore(ctx context.Context, id any) error {
	m, err := r.softDeleteModel("restore")
	if err != nil {
		return err
	}
	model := any(new(T))
	if br, ok := model.(BeforeRestore); ok {
		if err := br.BeforeRestore(ctx, id); err != nil {
			return err
		}
	}
	query := fmt.Sprintf("UPDATE %s SET deleted_at = NULL WHERE %s = $1", r.tableName(), idColumn(m))
	if _, err := r.write(ctx, AuditActionRestore, id, nil, query, id); err != nil {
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
	affected, err := r.write(ctx, AuditActionPurge, nil, nil, query)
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
	out := make([]*T, len(rows))
	for i := range rows {
		out[i] = &rows[i]
	}
	return out, nil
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
		return nil, &ORMError{Code: ErrCodeNotFound, Message: "not found"}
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

// FindPage returns a page of results and total count with the same filters
func (r *repo[T]) FindPage(ctx context.Context, page PageRequest, conditions ...Condition) (Page[T], error) {
	total, err := r.Count(ctx, conditions...)
	if err != nil {
		return Page[T]{}, err
	}
	qb, err := r.query(conditions...)
	if err != nil {
		return Page[T]{}, err
	}
	items, err := r.fetch(ctx, qb.OrderBy(page.OrderBy).Limit(page.Limit).Offset(page.Offset))
	if err != nil {
		return Page[T]{}, err
	}
	if items == nil {
		items = []*T{} // an empty page is [] in JSON
	}
	return Page[T]{Items: items, Total: total, Limit: page.Limit, Offset: page.Offset}, nil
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
	target, ok := writeTarget(r.exec).(copier)
	if !ok {
		return 0, &ORMError{Code: ErrCodeValidation, Message: "executor does not support COPY"}
	}
	table, _ := core.TableName(reflect.TypeFor[T]())
	query := fmt.Sprintf("COPY %s (%s) FROM STDIN", r.tableName(), strings.Join(quoteIdentifiers(columns), ", "))
	n, err := target.CopyFrom(ctx, pgx.Identifier{table}, columns, pgx.CopyFromRows(rows))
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

// Upsert performs INSERT ... ON CONFLICT (...) DO UPDATE SET col = EXCLUDED.col for given columns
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
	insert, args := r.insertSQL(v, slices.Concat(conflictCols, updateCols)...)
	query := fmt.Sprintf("%s ON CONFLICT (%s) DO UPDATE SET %s", insert, strings.Join(quoteIdentifiers(conflictCols), ", "), strings.Join(setParts, ", "))
	if _, err := r.write(ctx, AuditActionUpsert, nil, entity, query, args...); err != nil {
		return err
	}
	// model hook: AfterUpsert
	if au, ok := any(entity).(AfterUpsert); ok {
		return au.AfterUpsert(ctx)
	}
	return nil
}
