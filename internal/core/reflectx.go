package core

import (
	"reflect"
	"strings"
	"sync"

	sqlutil "github.com/kintsdev/norm/internal/sqlutil"
)

// Field maps one struct field to a column. Unexported and ignored fields have none.
type Field struct {
	Index         []int
	Column        string
	Quoted        string // the column as SQL
	PrimaryKey    bool
	AutoIncrement bool
	HasDefault    bool // has a default: token
	OnUpdateNow   bool // has on_update:now()
}

// StructMapping is what the norm/orm and db tags of a struct type say
type StructMapping struct {
	Fields         []Field
	FieldsByColumn map[string]Field // keyed by lower-case column name
	PrimaryKeys    []Field          // falls back to a field named id when no field is tagged
	VersionColumn  string
	HasSoftDelete  bool
	defaultTable   string
	customTable    bool // the model has a TableName method
}

var structMappingCache sync.Map // map[reflect.Type]*StructMapping

// StructMapper returns the cached mapping of a struct type or a pointer to one
func StructMapper(t reflect.Type) *StructMapping {
	t = Deref(t)
	if v, ok := structMappingCache.Load(t); ok {
		return v.(*StructMapping)
	}
	m := &StructMapping{
		FieldsByColumn: make(map[string]Field),
		defaultTable:   DefaultTableName(t),
		customTable:    reflect.PointerTo(t).Implements(reflect.TypeFor[tableNamer]()),
	}
	for sf := range t.Fields() {
		tag := Tag(sf)
		if !sf.IsExported() || IsIgnoredTag(tag) {
			continue
		}
		f := Field{Index: sf.Index, Column: Column(sf)}
		f.Quoted = sqlutil.QuoteQualified(f.Column)
		for _, token := range SplitTag(tag) {
			switch {
			case token == "primary_key", strings.HasPrefix(strings.ToLower(token), "primary_key:"):
				f.PrimaryKey = true
			case token == "auto_increment":
				f.AutoIncrement = true
			case token == "version":
				m.VersionColumn = f.Column
			case strings.HasPrefix(token, "default:"):
				f.HasDefault = true
			case strings.EqualFold(token, "on_update:now()"):
				f.OnUpdateNow = true
			}
		}
		if f.PrimaryKey {
			m.PrimaryKeys = append(m.PrimaryKeys, f)
		}
		if strings.EqualFold(f.Column, "deleted_at") {
			m.HasSoftDelete = true
		}
		m.Fields = append(m.Fields, f)
		m.FieldsByColumn[strings.ToLower(f.Column)] = f
	}
	if id, ok := m.FieldsByColumn["id"]; ok && len(m.PrimaryKeys) == 0 {
		m.PrimaryKeys = []Field{id}
	}
	structMappingCache.Store(t, m)
	return m
}

// Quote returns a column as SQL. It does not have to be one of the struct.
func (m *StructMapping) Quote(column string) string {
	if f, ok := m.FieldsByColumn[column]; ok && f.Column == column {
		return f.Quoted
	}
	return sqlutil.QuoteQualified(column)
}

// Deref strips all pointers from a type
func Deref(t reflect.Type) reflect.Type {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t
}

// Column returns the column name of a field: its db tag, or its name in snake case
func Column(f reflect.StructField) string {
	if col := f.Tag.Get("db"); col != "" {
		return col
	}
	return ToSnakeCase(f.Name)
}

// Tag returns the field's `norm` tag, falling back to the legacy `orm` tag
func Tag(f reflect.StructField) string {
	if tag := f.Tag.Get("norm"); tag != "" {
		return tag
	}
	return f.Tag.Get("orm")
}

// SplitTag splits a tag into trimmed, non-empty tokens at the commas outside parentheses
func SplitTag(tag string) []string {
	var tokens []string
	add := func(token string) {
		if token = strings.TrimSpace(token); token != "" {
			tokens = append(tokens, token)
		}
	}
	depth, start := 0, 0
	for i := range len(tag) {
		switch tag[i] {
		case '(':
			depth++
		case ')':
			depth = max(depth-1, 0)
		case ',':
			if depth == 0 {
				add(tag[start:i])
				start = i + 1
			}
		}
	}
	add(tag[start:])
	return tokens
}

// IsIgnoredTag reports whether a norm/orm tag excludes its field: one token is exactly "-" or "ignore".
// Values that merely contain them, such as default:-1, do not count.
func IsIgnoredTag(tag string) bool {
	for _, token := range SplitTag(tag) {
		if token == "-" || strings.EqualFold(token, "ignore") {
			return true
		}
	}
	return false
}

func ToSnakeCase(s string) string {
	var out []rune
	for i, r := range s {
		if r >= 'A' && r <= 'Z' {
			if i > 0 {
				out = append(out, '_')
			}
			r += 'a' - 'A'
		}
		out = append(out, r)
	}
	return string(out)
}

// DefaultTableName derives the table name from a model type: snake case plus "s"
func DefaultTableName(t reflect.Type) string { return ToSnakeCase(Deref(t).Name()) + "s" }

type tableNamer interface{ TableName() string }

// TableName returns the table of a model type and whether its TableName method chose it
func TableName(t reflect.Type) (name string, custom bool) {
	t = Deref(t)
	m := StructMapper(t)
	if m.customTable {
		return reflect.New(t).Interface().(tableNamer).TableName(), true
	}
	return m.defaultTable, false
}
