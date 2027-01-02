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
// before running a statement, so that one with an unusable dest has no effect. limit is the one of the
// statement, or 0.
func rowAppender(dest any, limit int) (func(pgx.Rows) error, error) {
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
		if n == slice.Cap() {
			slice.Grow(roomFor(n, limit))
		}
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

// roomFor returns how many more rows to make room for after n of them. A statement often returns as
// many as its limit allows. A high limit says little at first, but more with every row.
func roomFor(n, limit int) int {
	if limit > n {
		return min(limit-n, 100+9*n)
	}
	return max(4, n)
}

func invalidDest(dest any) error {
	return &ORMError{Code: ErrCodeValidation, Message: fmt.Sprintf("dest must be a non-nil pointer to a slice of structs or maps, not %T", dest)}
}

// structScanner scans rows into the fields of a struct that have a column in the result
type structScanner struct {
	row     reflect.Value
	targets []scanTarget // one per column, for the struct in row
	dests   []any
	texts   strings.Builder // the current block of short texts
}

// Short texts share blocks of memory, instead of one allocation for each of them. A program that keeps
// one of the texts keeps its whole block, so blocks are small and long texts are not in them.
const (
	maxSharedText = 128
	minTextBlock  = 256
	maxTextBlock  = 1024
)

func (s *structScanner) scan(rows pgx.Rows) error {
	first := s.targets == nil
	if first {
		s.targets = scanTargets(s.row, rows.FieldDescriptions())
		s.dests = make([]any, len(s.targets))
	}
	values := rows.RawValues()
	sharing, size := false, 0
	for i, raw := range values {
		target := &s.targets[i]
		s.dests[i] = target.dest
		switch {
		case raw == nil && !target.takesNull:
			s.dests[i] = nil
		case target.kind == plainText && !first && len(raw) <= maxSharedText: // pgx needs the first row to plan
			s.dests[i] = nil
			sharing = true
			size += len(raw)
		}
	}
	if err := rows.Scan(s.dests...); err != nil || !sharing {
		return err
	}
	s.shareTexts(values, size)
	return nil
}

// shareTexts sets the texts that scan left out, which have size bytes
func (s *structScanner) shareTexts(values [][]byte, size int) {
	if block := s.texts.Cap(); block-s.texts.Len() < size {
		s.texts.Reset() // starts a new block, the texts in the old one stay
		s.texts.Grow(max(size, minTextBlock, min(2*block, maxTextBlock)))
	}
	for i, raw := range values {
		if s.dests[i] == nil && s.targets[i].kind == plainText {
			start := s.texts.Len()
			s.texts.Write(raw)
			*s.targets[i].text = s.texts.String()[start:]
		}
	}
}

// into makes the scanner fill another struct of the same type
func (s *structScanner) into(row reflect.Value) {
	s.row = row
	for i := range s.targets {
		s.targets[i].point(row)
	}
}

// scanTarget is where the values of one result column go
type scanTarget struct {
	index     []int // of the field, nil when the struct has none for the column
	dest      any   // a pointer to the field, or a scanner that sets it
	takesNull bool  // false: NULL leaves the field at its zero value
	kind      textKind
	text      *string // the field of a plainText
}

// textKind says how a column gets into a field of kind string
type textKind int

const (
	notText     textKind = iota // it does not, or pgx knows how
	plainText                   // the bytes of the value are the text
	convertText                 // pgx needs a textScanner
)

func scanTargets(row reflect.Value, columns []pgconn.FieldDescription) []scanTarget {
	fields := core.StructMapper(row.Type()).FieldsByColumn
	targets := make([]scanTarget, len(columns))
	for i, column := range columns {
		f, ok := fields[strings.ToLower(column.Name)]
		if !ok {
			continue
		}
		field := row.FieldByIndex(f.Index)
		targets[i] = scanTarget{index: f.Index, takesNull: field.Kind() == reflect.Pointer}
		dest := field.Addr().Interface()
		if _, scans := dest.(sql.Scanner); !scans && core.Deref(field.Type()).Kind() == reflect.String {
			_, scansText := dest.(pgtype.TextScanner)
			_, scansBytes := dest.(pgtype.BytesScanner)
			switch {
			case slices.Contains(textOnRequest, column.DataTypeOID):
				targets[i].kind = convertText
			case slices.Contains(plainTexts, column.DataTypeOID) && !targets[i].takesNull && !scansText && !scansBytes:
				targets[i].kind = plainText
			}
		}
		targets[i].point(row)
	}
	return targets
}

// point makes the target a field of row
func (t *scanTarget) point(row reflect.Value) {
	if t.index == nil {
		return
	}
	field := row.FieldByIndex(t.index)
	switch t.dest = field.Addr().Interface(); t.kind {
	case convertText:
		t.dest = &textScanner{field: field}
	case plainText:
		t.text = field.Addr().Convert(reflect.TypeFor[*string]()).Interface().(*string)
	}
}

// plainTexts lists the types whose values pgx copies to a string field as they are
var plainTexts = []uint32{pgtype.TextOID, pgtype.VarcharOID, pgtype.BPCharOID}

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
