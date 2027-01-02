package norm

import (
	"database/sql"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	core "github.com/kintsdev/norm/internal/core"
)

// rowAppender checks dest and returns the function that appends the current row to it. Call it
// before running a statement, so that one with an unusable dest has no effect.
func rowAppender(dest any) (func(pgx.Rows) error, error) {
	if maps, ok := dest.(*[]map[string]any); ok && maps != nil {
		return func(rows pgx.Rows) error {
			values, err := rows.Values()
			if err != nil {
				return err
			}
			row := make(map[string]any, len(values))
			for i, field := range rows.FieldDescriptions() {
				row[field.Name] = values[i]
			}
			*maps = append(*maps, row)
			return nil
		}, nil
	}

	ptr := reflect.ValueOf(dest)
	if ptr.Kind() != reflect.Pointer || ptr.IsNil() || ptr.Elem().Kind() != reflect.Slice {
		return nil, invalidDest(dest)
	}
	slice := ptr.Elem()
	structType, pointers := slice.Type().Elem(), false
	if structType.Kind() == reflect.Pointer {
		structType, pointers = structType.Elem(), true
	}
	if structType.Kind() != reflect.Struct || len(core.StructMapper(structType).Fields) == 0 {
		return nil, invalidDest(dest)
	}

	// every row is scanned into the same struct and then copied
	row := reflect.New(structType).Elem()
	scanner := structScanner{row: row}
	return func(rows pgx.Rows) error {
		row.SetZero()
		if err := scanner.scan(rows); err != nil {
			return err
		}
		n := slice.Len()
		slice.Grow(1)
		slice.SetLen(n + 1)
		if pointers {
			item := reflect.New(structType)
			item.Elem().Set(row)
			slice.Index(n).Set(item)
		} else {
			slice.Index(n).Set(row)
		}
		return nil
	}, nil
}

func invalidDest(dest any) error {
	return &ORMError{Code: ErrCodeValidation, Message: fmt.Sprintf("dest must be a non-nil pointer to a slice of structs or maps, not %T", dest)}
}

// structScanner scans rows into the fields of one struct that have a column in the result
type structScanner struct {
	row     reflect.Value
	targets []scanTarget
	dests   []any
}

func (s *structScanner) scan(rows pgx.Rows) error {
	if s.targets == nil {
		s.targets = scanTargets(s.row, rows.FieldDescriptions())
		s.dests = make([]any, len(s.targets))
	}
	for i, raw := range rows.RawValues() {
		s.dests[i] = s.targets[i].dest
		if raw == nil && !s.targets[i].takesNull {
			s.dests[i] = nil
		}
	}
	return rows.Scan(s.dests...)
}

// scanTarget is where the values of one result column go
type scanTarget struct {
	dest      any  // nil when the struct has no field for the column
	takesNull bool // false: NULL leaves the field at its zero value
}

func scanTargets(row reflect.Value, columns []pgconn.FieldDescription) []scanTarget {
	fields := core.StructMapper(row.Type()).FieldsByColumn
	targets := make([]scanTarget, len(columns))
	for i, column := range columns {
		f, ok := fields[strings.ToLower(column.Name)]
		if !ok {
			continue
		}
		field := row.FieldByIndex(f.Index)
		targets[i] = scanTarget{dest: field.Addr().Interface(), takesNull: field.Kind() == reflect.Pointer}
		_, scans := targets[i].dest.(sql.Scanner)
		if !scans && core.Deref(field.Type()).Kind() == reflect.String && slices.Contains(textOnRequest, column.DataTypeOID) {
			targets[i].dest = &textScanner{field: field}
		}
	}
	return targets
}

// textOnRequest lists the types that pgx does not turn into text by itself for a string field
var textOnRequest = []uint32{
	pgtype.DateOID, pgtype.TimeOID, pgtype.TimestampOID, pgtype.TimestamptzOID, pgtype.IntervalOID,
	pgtype.ByteaOID, pgtype.InetOID, pgtype.CIDROID, pgtype.MacaddrOID, pgtype.Macaddr8OID,
	pgtype.JSONOID, pgtype.JSONBOID, pgtype.XMLOID,
}

// textScanner stores a value as text in a field of kind string or a pointer to one
type textScanner struct{ field reflect.Value }

func (s *textScanner) Scan(value any) error {
	var text string
	switch v := value.(type) {
	case nil:
		s.field.SetZero()
		return nil
	case string:
		text = v
	case []byte:
		text = string(v)
	case time.Time:
		text = v.String()
	default:
		return fmt.Errorf("cannot store %T in %s", value, s.field.Type())
	}
	field := s.field
	if field.Kind() == reflect.Pointer {
		field.Set(reflect.New(field.Type().Elem()))
		field = field.Elem()
	}
	field.SetString(text)
	return nil
}
