package norm

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

// statement is one SQL statement to run. All statements of the builder and the repository go through
// it, so that they are logged and measured alike and their errors are wrapped.
type statement struct {
	kn    *KintsNorm
	query string
	args  []any
	debug bool // log it whatever the log mode is
}

// exec runs a statement that returns no rows and returns the number of affected ones
func (s statement) exec(ctx context.Context, on dbExecuter) (int64, error) {
	started := time.Now()
	tag, err := on.Exec(ctx, s.query, s.args...)
	s.observe(ctx, "exec", started, err)
	return tag.RowsAffected(), wrapPgError(err, s.query, s.args)
}

// rows runs a statement with query and calls scan for at most limit rows (0: all). It returns how
// many rows were scanned.
func (s statement) rows(ctx context.Context, query func(ctx context.Context, sql string, args ...any) (pgx.Rows, error), limit int, scan func(pgx.Rows) error) (int, error) {
	started := time.Now()
	n := 0
	rows, err := query(ctx, s.query, s.args...)
	if err == nil {
		for err == nil && (limit == 0 || n < limit) && rows.Next() {
			if err = scan(rows); err == nil {
				n++
			}
		}
		rows.Close()
		if err == nil {
			err = rows.Err() // most errors of a statement only show up here
		}
	}
	if failed, ok := errors.AsType[pgx.ErrPreprocessingBatch](err); ok && failed.SQL() != s.query {
		s.query, s.args = failed.SQL(), nil // pgx prepares a whole batch before it runs the first statement
	}
	s.observe(ctx, "query", started, err)
	return n, wrapPgError(err, s.query, s.args)
}

// observe logs a finished statement and reports it to the metrics. kind is "query" or "exec".
func (s statement) observe(ctx context.Context, kind string, started time.Time, err error) {
	elapsed := time.Since(started)
	kn := s.kn
	if kn == nil {
		return
	}
	if kn.metrics != nil {
		kn.metrics.QueryDuration(elapsed, s.query)
		if err != nil {
			kn.metrics.ErrorCount(errorType(err))
		}
	}
	// logging governed by global mode or forced via Debug()
	debug := s.debug || kn.logMode >= LogInfo
	slow := kn.slowQueryThreshold > 0 && elapsed > kn.slowQueryThreshold
	failed := err != nil && (s.debug || kn.logMode != LogSilent)
	if kn.logger == nil || !debug && !slow && !failed {
		return
	}
	fields := kn.makeLogFields(ctx, s.query, s.args)
	if debug {
		kn.logger.Debug(kind, fields...)
	}
	if slow {
		kn.logger.Warn("slow_"+kind, slices.Concat(fields, []Field{{Key: "duration_ms", Value: elapsed.Milliseconds()}})...)
	}
	if failed {
		kn.logger.Error(kind+"_error", slices.Concat(fields, []Field{{Key: "error", Value: err}})...)
	}
}

// errorType names the kind of an error for Metrics.ErrorCount
func errorType(err error) string {
	names := map[ErrorCode]string{
		ErrCodeConnection: "connection", ErrCodeDuplicate: "duplicate", ErrCodeConstraint: "constraint",
		ErrCodeTransaction: "transaction", ErrCodeValidation: "validation", ErrCodeInvalidColumn: "invalid_column",
		ErrCodeInvalidFunction: "invalid_function", ErrCodeInvalidCast: "invalid_cast", ErrCodeStringTooLong: "string_too_long",
	}
	if oe, ok := errors.AsType[*ORMError](wrapPgError(err, "", nil)); ok {
		if name, ok := names[oe.Code]; ok {
			return name
		}
	}
	if isUnavailable(err) {
		return "connection"
	}
	return "other"
}

// batchSender is implemented by both the pool and pgx.Tx
type batchSender interface {
	SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults
}

// queryOf lets statement.rows read the next result of a batch
func queryOf(results pgx.BatchResults) func(context.Context, string, ...any) (pgx.Rows, error) {
	return func(context.Context, string, ...any) (pgx.Rows, error) { return results.Query() }
}

// sendBatch sends statements in one round trip and calls read for each of them, in order, until one
// returns an error. read must take the result of its statement.
func sendBatch(ctx context.Context, to batchSender, statements []statement, read func(i int, results pgx.BatchResults) error) (err error) {
	kn := statements[0].kn
	if kn != nil && kn.breaker != nil {
		if err := kn.breaker.before(); err != nil {
			statements[0].observe(ctx, "query", time.Now(), err)
			return wrapPgError(err, statements[0].query, statements[0].args)
		}
		defer func() { kn.breaker.done(err) }()
	}
	batch := &pgx.Batch{}
	for _, s := range statements {
		batch.Queue(s.query, s.args...)
	}
	results := to.SendBatch(ctx, batch)
	defer results.Close() //nolint:errcheck // read reports the errors
	for i := range statements {
		if err := read(i, results); err != nil {
			return err
		}
	}
	return nil
}
