package norm

import (
	"encoding/hex"
	"fmt"
	"log"
	"reflect"
	"strings"
	"time"

	sqlutil "github.com/kintsdev/norm/internal/sqlutil"
)

// Field represents a structured logging field
type Field struct {
	Key   string
	Value any
}

// LogMode controls verbosity of ORM logging
type LogMode int

const (
	// LogSilent disables all logs unless a chain explicitly enables debug
	LogSilent LogMode = iota
	// LogError logs only errors
	LogError
	// LogWarn logs warnings and errors (unused for now but reserved)
	LogWarn
	// LogInfo logs queries and errors
	LogInfo
	// LogDebug logs everything at debug level
	LogDebug
)

type Logger interface {
	Debug(msg string, fields ...Field)
	Info(msg string, fields ...Field)
	Warn(msg string, fields ...Field)
	Error(msg string, fields ...Field)
}

// NoopLogger is a default no-op logger
type NoopLogger struct{}

func (NoopLogger) Debug(msg string, fields ...Field) {}
func (NoopLogger) Info(msg string, fields ...Field)  {}
func (NoopLogger) Warn(msg string, fields ...Field)  {}
func (NoopLogger) Error(msg string, fields ...Field) {}

// StdLogger logs to the standard library logger
type StdLogger struct{}

func (StdLogger) Debug(msg string, fields ...Field) { stdLogPrint("DEBUG", msg, fields...) }
func (StdLogger) Info(msg string, fields ...Field)  { stdLogPrint("INFO", msg, fields...) }
func (StdLogger) Warn(msg string, fields ...Field)  { stdLogPrint("WARN", msg, fields...) }
func (StdLogger) Error(msg string, fields ...Field) { stdLogPrint("ERROR", msg, fields...) }

// stdLogPrint prints a statement as SQL that can be pasted, with the other fields in a comment
func stdLogPrint(level string, msg string, fields ...Field) {
	var stmt string
	var others []Field
	for _, f := range fields {
		switch f.Key {
		case "stmt":
			stmt, _ = f.Value.(string)
		case "sql", "args": // part of the statement
		default:
			others = append(others, f)
		}
	}
	switch {
	case stmt == "":
		log.Printf("[%s] %s %s", level, msg, formatFields(fields))
	case len(others) == 0:
		log.Print(stmt)
	default:
		comment := strings.ReplaceAll(formatFields(others), "\n", " ")
		log.Printf("%s -- [%s] %s %s", stmt, level, msg, comment)
	}
}

func formatFields(fields []Field) string {
	if len(fields) == 0 {
		return ""
	}
	parts := make([]string, 0, len(fields))
	for _, f := range fields {
		var val string
		if s, ok := f.Value.(string); ok {
			val = s
		} else {
			val = fmt.Sprintf("%v", f.Value)
		}
		parts = append(parts, f.Key+"="+val)
	}
	return strings.Join(parts, " ")
}

// inlineSQL returns a paste-ready SQL with all $n placeholders inlined as SQL literals and a trailing semicolon
func inlineSQL(query string, args []any) string {
	inlined := sqlutil.RewritePlaceholders(query, func(out *strings.Builder, n int, _ string) {
		if n < 1 || n > len(args) {
			sqlutil.WritePlaceholder(out, n)
			return
		}
		out.WriteString(sqlLiteral(args[n-1]))
	})
	if strings.HasSuffix(strings.TrimSpace(inlined), ";") {
		return inlined
	}
	return inlined + ";"
}

func sqlLiteral(v any) string {
	if v == nil {
		return "NULL"
	}
	switch t := v.(type) {
	case string:
		return "'" + escapeSQLString(t) + "'"
	case []byte:
		// Represent bytea as decode(hex,'hex') for easy psql paste
		return "decode('" + strings.ToUpper(hex.EncodeToString(t)) + "','hex')"
	case bool:
		if t {
			return "TRUE"
		}
		return "FALSE"
	case time.Time:
		return "'" + t.Format(time.RFC3339Nano) + "'"
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return fmt.Sprintf("%v", v)
	}
	return "'" + escapeSQLString(fmt.Sprintf("%v", v)) + "'"
}

func escapeSQLString(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}
