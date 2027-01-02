package norm

import (
	"context"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	sqlutil "github.com/kintsdev/norm/internal/sqlutil"
)

// dbExecuter abstracts pgxpool.Pool and pgx.Tx
type dbExecuter interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// guard puts the circuit breaker, if there is one, in front of exec
func (kn *KintsNorm) guard(exec dbExecuter) dbExecuter {
	if kn == nil || kn.breaker == nil {
		return exec
	}
	return breakerExecuter{kn: kn, exec: exec}
}

// executer runs reads on the read pool, when there is one, and everything else on the primary pool
func (kn *KintsNorm) executer() dbExecuter {
	if kn.readPool != nil {
		return routingExecuter{kn: kn}
	}
	return kn.guard(kn.pool)
}

// breakerExecuter wraps a dbExecuter with circuit breaker checks
type breakerExecuter struct {
	kn   *KintsNorm
	exec dbExecuter
}

func (b breakerExecuter) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	if err := b.kn.breaker.before(); err != nil {
		return pgconn.CommandTag{}, err
	}
	tag, err := b.exec.Exec(ctx, sql, arguments...)
	b.kn.breaker.done(err)
	return tag, err
}

func (b breakerExecuter) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if err := b.kn.breaker.before(); err != nil {
		return nil, err
	}
	rows, err := b.exec.Query(ctx, sql, args...)
	if err != nil {
		b.kn.breaker.done(err)
		return rows, err
	}
	// most errors of a query arrive while its rows are read
	return &rowsWithAfter{Rows: rows, after: b.kn.breaker.done}, nil
}

func (b breakerExecuter) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if err := b.kn.breaker.before(); err != nil {
		// emulate a Row with immediate error; pgx.Row is interface with Scan method
		return errorRow{err: err}
	}
	return &rowWithAfter{Row: b.exec.QueryRow(ctx, sql, args...), after: b.kn.breaker.done}
}

// rowsWithAfter wraps Rows to call a callback once all rows are read or the rows are closed
type rowsWithAfter struct {
	pgx.Rows
	after func(error)
	once  sync.Once
}

func (r *rowsWithAfter) finish() { r.once.Do(func() { r.after(r.Err()) }) }

func (r *rowsWithAfter) Next() bool {
	if r.Rows.Next() {
		return true
	}
	r.finish()
	return false
}

func (r *rowsWithAfter) Close() {
	r.Rows.Close()
	r.finish()
}

// errorRow implements pgx.Row that always returns error on Scan
type errorRow struct{ err error }

func (e errorRow) Scan(dest ...any) error { return e.err }

// rowWithAfter wraps a Row to call a callback after Scan
type rowWithAfter struct {
	pgx.Row
	after func(error)
	once  sync.Once
}

func (r *rowWithAfter) Scan(dest ...any) error {
	err := r.Row.Scan(dest...)
	r.once.Do(func() { r.after(err) })
	return err
}

// routingExecuter routes statements that only read to the read pool and all others to the primary pool
type routingExecuter struct{ kn *KintsNorm }

func (r routingExecuter) route(sql string) dbExecuter {
	if sqlutil.IsReadOnly(sql) {
		return r.kn.guard(r.kn.ReadPool())
	}
	return r.kn.guard(r.kn.pool)
}

func (r routingExecuter) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	return r.kn.guard(r.kn.pool).Exec(ctx, sql, arguments...)
}

func (r routingExecuter) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return r.route(sql).Query(ctx, sql, args...)
}

func (r routingExecuter) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return r.route(sql).QueryRow(ctx, sql, args...)
}

// txBeginner opens a transaction: a real one on the pool, a savepoint on a pgx.Tx
type txBeginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// copier is implemented by both the pool and pgx.Tx
type copier interface {
	CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, src pgx.CopyFromSource) (int64, error)
}

// target strips the breaker and routing wrappers and returns what statements run on: the bound
// transaction or one of the pools
func target(exec dbExecuter, readOnly bool) dbExecuter {
	switch e := exec.(type) {
	case breakerExecuter:
		return target(e.exec, readOnly)
	case routingExecuter:
		if readOnly {
			return e.kn.ReadPool()
		}
		return e.kn.pool
	default:
		return exec
	}
}
