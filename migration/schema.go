package migration

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// querier is the part of a pool or transaction that reading the schema needs
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// table is what the database has under one table name
type table struct {
	droppable   bool // false for views and foreign tables
	columns     map[string]column
	indexes     map[string]bool   // name to uniqueness
	constraints map[string]bool   // name to whether it is a foreign key
	comments    map[string]string // column name to text
}

type column struct {
	dataType string // see canonicalPgType
	nullable bool
}

// readSchema reads the tables of the public schema
func readSchema(ctx context.Context, db querier) (map[string]*table, error) {
	tables := map[string]*table{}
	var name, item, text string
	var flag bool
	// each calls fn for every row; fn only gets tables that the first query found
	each := func(sql string, dest []any, fn func(t *table)) error {
		rows, err := db.Query(ctx, sql)
		if err != nil {
			return err
		}
		_, err = pgx.ForEachRow(rows, dest, func() error {
			if t := tables[name]; t != nil {
				fn(t)
			}
			return nil
		})
		return err
	}

	rows, err := db.Query(ctx, `
		SELECT table_name, table_type = 'BASE TABLE'
		FROM information_schema.tables
		WHERE table_schema = 'public'`)
	if err != nil {
		return nil, err
	}
	if _, err := pgx.ForEachRow(rows, []any{&name, &flag}, func() error {
		tables[name] = &table{
			droppable: flag, columns: map[string]column{}, indexes: map[string]bool{},
			constraints: map[string]bool{}, comments: map[string]string{},
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if err := each(`
		SELECT t.relname, a.attname, format_type(a.atttypid, a.atttypmod), NOT (a.attnotnull OR y.typnotnull)
		FROM pg_attribute a
		JOIN pg_class t ON t.oid = a.attrelid
		JOIN pg_type y ON y.oid = a.atttypid
		WHERE t.relnamespace = 'public'::regnamespace AND a.attnum > 0 AND NOT a.attisdropped`, []any{&name, &item, &text, &flag},
		func(t *table) { t.columns[item] = column{dataType: canonicalPgType(text), nullable: flag} }); err != nil {
		return nil, err
	}
	if err := each(`
		SELECT t.relname, i.relname, x.indisunique
		FROM pg_index x
		JOIN pg_class t ON t.oid = x.indrelid
		JOIN pg_class i ON i.oid = x.indexrelid
		WHERE t.relnamespace = 'public'::regnamespace`, []any{&name, &item, &flag},
		func(t *table) { t.indexes[item] = flag }); err != nil {
		return nil, err
	}
	if err := each(`
		SELECT t.relname, c.conname, c.contype = 'f'
		FROM pg_constraint c
		JOIN pg_class t ON t.oid = c.conrelid
		WHERE t.relnamespace = 'public'::regnamespace`, []any{&name, &item, &flag},
		func(t *table) { t.constraints[item] = flag }); err != nil {
		return nil, err
	}
	if err := each(`
		SELECT t.relname, a.attname, d.description
		FROM pg_description d
		JOIN pg_class t ON t.oid = d.objoid
		JOIN pg_attribute a ON a.attrelid = d.objoid AND a.attnum = d.objsubid
		WHERE d.classoid = 'pg_class'::regclass AND d.objsubid > 0 AND t.relnamespace = 'public'::regnamespace`, []any{&name, &item, &text},
		func(t *table) { t.comments[item] = text }); err != nil {
		return nil, err
	}
	return tables, nil
}
