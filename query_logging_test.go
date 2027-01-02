package norm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

type recLogger struct{ lines []string }

func (l *recLogger) log(level, msg string, fields []Field) {
	l.lines = append(l.lines, level+" "+msg+" "+formatFields(fields))
}
func (l *recLogger) Debug(msg string, fields ...Field) { l.log("debug", msg, fields) }
func (l *recLogger) Info(msg string, fields ...Field)  { l.log("info", msg, fields) }
func (l *recLogger) Warn(msg string, fields ...Field)  { l.log("warn", msg, fields) }
func (l *recLogger) Error(msg string, fields ...Field) { l.log("error", msg, fields) }

type recMetrics struct {
	NoopMetrics
	queries int
	errors  []string
}

func (m *recMetrics) QueryDuration(time.Duration, string) { m.queries++ }
func (m *recMetrics) ErrorCount(errorType string)         { m.errors = append(m.errors, errorType) }

// Every way to run a statement logs, measures and masks alike.
func TestEveryStatementIsObserved(t *testing.T) {
	type note struct {
		ID   int64  `db:"id" norm:"primary_key,auto_increment"`
		Text string `db:"text"`
	}
	ctx := context.Background()
	out := &[]map[string]any{}
	notes := func(qb *QueryBuilder) *repo[note] { return &repo[note]{kn: qb.kn, exec: qb.exec} }
	calls := map[string]func(*QueryBuilder) error{
		"query": func(qb *QueryBuilder) error { return qb.Where("a = ?", "secret").Find(ctx, out) },
		"exec":  func(qb *QueryBuilder) error { return qb.Raw("DELETE FROM t WHERE a = ?", "secret").Exec(ctx) },
		"exec delete": func(qb *QueryBuilder) error {
			_, err := qb.Where("a = ?", "secret").Delete(ctx)
			return err
		},
		"exec insert": func(qb *QueryBuilder) error {
			_, err := qb.Insert("a").Values("secret").ExecInsert(ctx, nil)
			return err
		},
		"exec update": func(qb *QueryBuilder) error {
			_, err := qb.AllRows().Set("a = ?", "secret").ExecUpdate(ctx, nil)
			return err
		},
		"query insert": func(qb *QueryBuilder) error {
			_, err := qb.Insert("a").Values("secret").Returning("a").ExecInsert(ctx, out)
			return err
		},
		"query update": func(qb *QueryBuilder) error {
			_, err := qb.AllRows().Set("a = ?", "secret").Returning("a").ExecUpdate(ctx, out)
			return err
		},
		"query repository create": func(qb *QueryBuilder) error { return notes(qb).Create(ctx, &note{Text: "secret"}) },
		"query repository upsert": func(qb *QueryBuilder) error {
			return notes(qb).Upsert(ctx, &note{Text: "secret"}, []string{"text"}, []string{"text"})
		},
		"exec repository update": func(qb *QueryBuilder) error { return notes(qb).Update(ctx, &note{ID: 1, Text: "secret"}) },
		"exec repository update partial": func(qb *QueryBuilder) error {
			return notes(qb).UpdatePartial(ctx, 1, map[string]any{"text": "secret"})
		},
		"exec repository delete": func(qb *QueryBuilder) error { return notes(qb).Delete(ctx, "secret") },
	}
	for name, call := range calls {
		kind, _, _ := strings.Cut(name, " ")
		for _, mask := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s masked=%v", name, mask), func(t *testing.T) {
				logger, metrics := &recLogger{}, &recMetrics{}
				kn := &KintsNorm{logger: logger, metrics: metrics, logMode: LogDebug, maskParams: mask, slowQueryThreshold: 1}
				boom := errors.New("boom")
				if err := call((&QueryBuilder{kn: kn, exec: &fakeExec{err: boom, delay: time.Microsecond}}).Table("t")); !errors.Is(err, boom) {
					t.Fatalf("got %v", err)
				}
				if len(logger.lines) != 3 || metrics.queries != 1 || !slices.Equal(metrics.errors, []string{"other"}) {
					t.Fatalf("%d measurements, errors %q, log:\n%s", metrics.queries, metrics.errors, strings.Join(logger.lines, "\n"))
				}
				for i, start := range []string{"debug " + kind, "warn slow_" + kind, "error " + kind + "_error"} {
					line := logger.lines[i]
					if !strings.HasPrefix(line, start+" ") || strings.Contains(line, "secret") == mask {
						t.Errorf("line %d: %s", i, line)
					}
				}
				if !strings.Contains(logger.lines[2], "error=boom") || !strings.Contains(logger.lines[1], "duration_ms=") {
					t.Errorf("details missing:\n%s", strings.Join(logger.lines, "\n"))
				}
			})
		}
	}
}

func TestLogModes(t *testing.T) {
	for _, tt := range []struct {
		mode  LogMode
		debug bool
		want  int
	}{
		{LogSilent, false, 0}, {LogError, false, 1}, {LogWarn, false, 1}, {LogInfo, false, 2},
		{LogSilent, true, 2}, {LogError, true, 2}, // Debug() logs regardless of the mode
	} {
		logger := &recLogger{}
		qb := (&QueryBuilder{kn: &KintsNorm{logger: logger, logMode: tt.mode}, exec: &fakeExec{err: errors.New("x")}}).Table("t")
		if tt.debug {
			qb.Debug()
		}
		_ = qb.Find(context.Background(), &[]map[string]any{})
		if len(logger.lines) != tt.want {
			t.Errorf("mode %d, Debug() %v: %d lines, want %d", tt.mode, tt.debug, len(logger.lines), tt.want)
		}
	}
}

func TestErrorType(t *testing.T) {
	for _, tt := range []struct {
		err  error
		want string
	}{
		{&pgconn.PgError{Code: "23505"}, "duplicate"},
		{&pgconn.PgError{Code: "23503"}, "constraint"},
		{&pgconn.PgError{Code: "40001"}, "transaction"},
		{&pgconn.PgError{Code: "42703"}, "invalid_column"},
		{fmt.Errorf("dial: %w", &pgconn.ConnectError{}), "connection"},
		{errCircuitOpen, "connection"},
		{&pgconn.PgError{Code: "42601"}, "validation"},
		{context.Canceled, "transaction"},
		{errors.New("boom"), "other"},
	} {
		if got := errorType(tt.err); got != tt.want {
			t.Errorf("%v: %q, want %q", tt.err, got, tt.want)
		}
	}
}
