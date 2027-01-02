package norm

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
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
}

func (m *recMetrics) QueryDuration(time.Duration, string) { m.queries++ }

// Every way to run a statement logs, measures and masks alike.
func TestEveryStatementIsObserved(t *testing.T) {
	ctx := context.Background()
	out := &[]map[string]any{}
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
			_, err := qb.Set("a = ?", "secret").ExecUpdate(ctx, nil)
			return err
		},
		"query insert": func(qb *QueryBuilder) error {
			_, err := qb.Insert("a").Values("secret").Returning("a").ExecInsert(ctx, out)
			return err
		},
		"query update": func(qb *QueryBuilder) error {
			_, err := qb.Set("a = ?", "secret").Returning("a").ExecUpdate(ctx, out)
			return err
		},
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
				if len(logger.lines) != 3 || metrics.queries != 1 {
					t.Fatalf("%d measurements, log:\n%s", metrics.queries, strings.Join(logger.lines, "\n"))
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
