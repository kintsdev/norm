package migration

import (
	"reflect"
	"strings"
	"time"

	core "github.com/kintsdev/norm/internal/core"
)

// fieldTag represents parsed metadata for a struct field
type fieldTag struct {
	DBName              string
	DBType              string
	PrimaryKey          bool
	PKGroup             string
	AutoInc             bool
	Unique              bool
	UniqueGroup         string
	UniqueName          string
	NotNull             bool
	Default             string
	Index               bool
	IndexName           string
	IndexMethod         string // btree, gin, hash
	IndexWhere          string
	FKTable             string
	FKColumn            string
	FKName              string
	FKOnDelete          string
	FKOnUpdate          string
	FKDeferrable        bool
	FKInitiallyDeferred bool
	RenameFrom          string
	Collate             string
	Comment             string
}

type modelInfo struct {
	TableName       string
	RenameTableFrom string // non-empty if table was renamed from old name
	Fields          []fieldTag
}

// TableNamer can be implemented by a model to override the default table name.
type TableNamer interface {
	TableName() string
}

// TableRenamer can be implemented by a model to indicate a table rename.
// When AutoMigrate detects the old table exists, it renames it to the new name.
type TableRenamer interface {
	RenameTableFrom() string
}

// quoteIdent wraps an identifier with double quotes to avoid reserved word collisions
func quoteIdent(id string) string {
	if id == "" {
		return id
	}
	// naive: escape any embedded quotes by doubling
	id = strings.ReplaceAll(id, "\"", "\"\"")
	return "\"" + id + "\""
}

func parseModel(model any) modelInfo {
	t := core.Deref(reflect.TypeOf(model))
	if v := reflect.ValueOf(model); v.Kind() == reflect.Struct { // methods may have a pointer receiver
		p := reflect.New(t)
		p.Elem().Set(v)
		model = p.Interface()
	}
	mi := modelInfo{TableName: core.DefaultTableName(t)}
	// Allow model to override table name
	if tn, ok := model.(TableNamer); ok {
		mi.TableName = tn.TableName()
	}
	// Allow model to signal a table rename
	if tr, ok := model.(TableRenamer); ok {
		mi.RenameTableFrom = tr.RenameTableFrom()
	}
	for f := range t.Fields() {
		tag := core.Tag(f)
		if !f.IsExported() || core.IsIgnoredTag(tag) {
			continue
		}
		ft := fieldTag{DBName: core.Column(f), DBType: mapGoTypeToPgType(f.Type, tag)}
		for _, p := range core.SplitTag(tag) {
			switch {
			case p == "primary_key":
				ft.PrimaryKey = true
			case strings.HasPrefix(strings.ToLower(p), "primary_key:"):
				ft.PrimaryKey = true
				ft.PKGroup = strings.TrimSpace(p[strings.Index(p, ":")+1:])
			case p == "auto_increment":
				ft.AutoInc = true
			case p == "unique":
				ft.Unique = true
			case strings.HasPrefix(strings.ToLower(p), "unique:"):
				ft.Unique = true
				ft.UniqueGroup = strings.TrimSpace(p[strings.Index(p, ":")+1:])
			case strings.HasPrefix(strings.ToLower(p), "unique_name:"):
				ft.UniqueName = strings.TrimSpace(p[strings.Index(p, ":")+1:])
			case p == "not_null":
				ft.NotNull = true
			case strings.EqualFold(p, "nullable"):
				ft.NotNull = false
			case strings.HasPrefix(p, "default:"):
				ft.Default = strings.TrimPrefix(p, "default:")
			case p == "index":
				ft.Index = true
			case strings.HasPrefix(strings.ToLower(p), "index:"):
				ft.Index = true
				ft.IndexName = strings.TrimSpace(p[strings.Index(p, ":")+1:])
			case strings.HasPrefix(strings.ToLower(p), "index_where:"):
				ft.IndexWhere = strings.TrimSpace(p[strings.Index(p, ":")+1:])
			case strings.HasPrefix(strings.ToLower(p), "using:") || strings.HasPrefix(strings.ToLower(p), "index_type:"):
				ft.IndexMethod = strings.TrimSpace(p[strings.Index(p, ":")+1:])
			case strings.HasPrefix(strings.ToLower(p), "on_update:"):
				// used when rows are written, not for the schema
			case p == "version":
				ft.DBType = "BIGINT"
			case strings.HasPrefix(strings.ToLower(p), "fk:") || strings.HasPrefix(strings.ToLower(p), "references:"):
				ref := p[strings.Index(p, ":")+1:]
				if i := strings.Index(ref, "("); i > 0 && strings.HasSuffix(ref, ")") {
					ft.FKTable = ref[:i]
					ft.FKColumn = strings.TrimSuffix(ref[i+1:], ")")
				}
			case strings.HasPrefix(strings.ToLower(p), "fk_name:"):
				ft.FKName = strings.TrimSpace(p[strings.Index(p, ":")+1:])
			case strings.HasPrefix(strings.ToLower(p), "on_delete:"):
				ft.FKOnDelete = strings.TrimSpace(p[strings.Index(p, ":")+1:])
			case strings.HasPrefix(strings.ToLower(p), "on_update_fk:"):
				ft.FKOnUpdate = strings.TrimSpace(p[strings.Index(p, ":")+1:])
			case strings.EqualFold(p, "deferrable"):
				ft.FKDeferrable = true
			case strings.EqualFold(p, "initially_deferred") || strings.EqualFold(p, "initdeferred"):
				ft.FKInitiallyDeferred = true
			case strings.HasPrefix(strings.ToLower(p), "rename:"):
				ft.RenameFrom = strings.TrimPrefix(p, "rename:")
			case strings.HasPrefix(strings.ToLower(p), "collate:"):
				ft.Collate = strings.TrimSpace(p[strings.Index(p, ":")+1:])
			case strings.HasPrefix(strings.ToLower(p), "comment:"):
				ft.Comment = strings.TrimSpace(p[strings.Index(p, ":")+1:])
			case strings.HasPrefix(strings.ToLower(p), "type:"):
				ft.DBType = strings.TrimSpace(p[strings.Index(p, ":")+1:])
			default:
				// If token looks like a type override e.g. varchar(50), numeric/decimal, citext
				lp := strings.ToLower(p)
				if strings.Contains(p, "(") || lp == "text" || strings.HasPrefix(lp, "varchar") || strings.HasPrefix(lp, "numeric") || strings.HasPrefix(lp, "decimal") || lp == "citext" {
					ft.DBType = p
				}
			}
		}
		mi.Fields = append(mi.Fields, ft)
	}
	return mi
}

func mapGoTypeToPgType(t reflect.Type, ormTag string) string {
	t = core.Deref(t)
	switch t.Kind() {
	case reflect.Array:
		// Map fixed-size 16-byte arrays to UUID
		if t.Len() == 16 && t.Elem().Kind() == reflect.Uint8 {
			return "UUID"
		}
	case reflect.Int8, reflect.Int16, reflect.Int32:
		return "INTEGER"
	case reflect.Int, reflect.Int64:
		return "BIGINT"
	case reflect.Uint8, reflect.Uint16, reflect.Uint32:
		return "INTEGER"
	case reflect.Uint, reflect.Uint64:
		return "BIGINT"
	case reflect.Bool:
		return "BOOLEAN"
	case reflect.Float32:
		return "REAL"
	case reflect.Float64:
		return "DOUBLE PRECISION"
	case reflect.String:
		// default string; may be overridden by orm tag
		if strings.Contains(strings.ToLower(ormTag), "varchar") {
			return ormTag
		}
		return "TEXT"
	case reflect.Struct:
		if t == reflect.TypeFor[time.Time]() {
			return "TIMESTAMPTZ"
		}
		// Heuristic: common UUID struct types from popular packages
		// If the type is named UUID and package path contains "uuid", treat as UUID
		if strings.EqualFold(t.Name(), "UUID") && strings.Contains(strings.ToLower(t.PkgPath()), "uuid") {
			return "UUID"
		}
	}
	return "TEXT"
}
