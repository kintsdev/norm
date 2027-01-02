package migration

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/kintsdev/norm/internal/sqlutil"
)

var migFileRe = regexp.MustCompile(`^(\d+)_.*\.(up|down)\.sql$`)

type filePair struct {
	version  int64
	up, down migrationFile
}

type migrationFile struct{ path, sql string }

func (f migrationFile) isEmpty() bool { return strings.TrimSpace(f.sql) == "" }

// MigrateUpDir applies pending .up.sql migrations from dir in ascending version order. It is an error
// if the file of an applied version has changed.
func (m *Migrator) MigrateUpDir(ctx context.Context, dir string) error {
	if dir == "" {
		return errors.New("empty dir")
	}
	pairs, err := loadMigrationPairs(dir)
	if err != nil || len(pairs) == 0 {
		return err
	}
	return m.locked(ctx, func(tx pgx.Tx) error {
		applied, err := appliedChecksums(ctx, tx)
		if err != nil {
			return err
		}
		for _, p := range pairs {
			if checksum, ok := applied[p.version]; ok {
				if checksum != "" && checksum != computeChecksum(p.up.sql) {
					return fmt.Errorf("version %d is applied, but not with the content of %s: the file was changed afterwards, or the version belongs to another migration", p.version, p.up.path)
				}
				continue
			}
			if p.up.isEmpty() {
				return fmt.Errorf("missing up sql for version %d", p.version)
			}
			// without arguments pgx sends the file as it is, so the server finds the statements
			if _, err := tx.Exec(ctx, p.up.sql); err != nil {
				return fmt.Errorf("apply up %d failed in %s: %w", p.version, p.up.path, err)
			}
			if err := recordVersion(ctx, tx, p.version, p.up.sql); err != nil {
				return err
			}
		}
		return nil
	})
}

// MigrateDownDir rolls back the last N applied migrations using .down.sql files
func (m *Migrator) MigrateDownDir(ctx context.Context, dir string, steps int) error {
	pairs, err := loadMigrationPairs(dir)
	if err != nil || len(pairs) == 0 {
		return err
	}
	return m.locked(ctx, func(tx pgx.Tx) error {
		applied, err := appliedVersions(ctx, tx)
		if err != nil {
			return err
		}
		applied = slices.DeleteFunc(applied, func(v int64) bool { return v < 0 }) // recorded by AutoMigrate
		for _, v := range applied[:min(max(steps, 1), len(applied))] {
			i := slices.IndexFunc(pairs, func(p filePair) bool { return p.version == v })
			if i < 0 || pairs[i].down.isEmpty() {
				return fmt.Errorf("missing down sql for version %d", v)
			}
			down := pairs[i].down
			if err := m.manualOpts.check(down.sql); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, down.sql); err != nil {
				return fmt.Errorf("apply down %d failed in %s: %w", v, down.path, err)
			}
			if err := removeVersion(ctx, tx, v); err != nil {
				return err
			}
		}
		return nil
	})
}

// loadMigrationPairs reads the migration files below dir, sorted by version
func loadMigrationPairs(dir string) ([]filePair, error) {
	byVersion := map[int64]filePair{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		match := migFileRe.FindStringSubmatch(d.Name())
		if d.IsDir() || match == nil {
			return nil
		}
		version, err := strconv.ParseInt(match[1], 10, 64)
		if err != nil {
			return fmt.Errorf("migration version of %s: %w", path, err)
		}
		sql, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		pair := byVersion[version]
		pair.version = version
		file := &pair.up
		if match[2] == "down" {
			file = &pair.down
		}
		if file.path != "" {
			return fmt.Errorf("two %s migrations have version %d: %s and %s", match[2], version, file.path, path)
		}
		*file = migrationFile{path: path, sql: string(sql)}
		byVersion[version] = pair
		return nil
	})
	if err != nil {
		return nil, err
	}
	return slices.SortedFunc(maps.Values(byVersion), func(a, b filePair) int { return cmp.Compare(a.version, b.version) }), nil
}

// check is the safety gate of down migrations: it refuses sql that drops a table or a column
// unless the options allow it
func (o ManualOptions) check(sql string) error {
	for _, stmt := range splitSQLStatements(sql) {
		table, column := findDrops(stmt, false)
		if table && !o.AllowTableDrop {
			return fmt.Errorf("DROP TABLE blocked by safety gate: %s", stmt)
		}
		if column && !o.AllowColumnDrop {
			return fmt.Errorf("DROP COLUMN blocked by safety gate: %s", stmt)
		}
	}
	return nil
}

// findDrops reports whether a statement drops a table or a column. In a DO block it also looks into
// the body and the strings there, which EXECUTE may run.
func findDrops(stmt string, inBlock bool) (table, column bool) {
	var tokens []string
	for _, token := range sqlutil.Tokens(stmt) {
		tokens = append(tokens, strings.ToLower(token))
	}
	at := func(i int) string {
		if i < len(tokens) {
			return tokens[i]
		}
		return ""
	}
	inBlock = inBlock || at(0) == "do"
	for i, token := range tokens {
		switch {
		case token == "drop":
			table = table || at(i+1) == "table"
			column = column || at(i+1) == "column"
		case token == "alter" && at(i+1) == "table":
			column = column || dropsColumn(tokens[i+2:])
		case inBlock && (token[0] == '$' || token[0] == '\''):
			for _, inner := range splitSQLStatements(unquote(token)) {
				t, c := findDrops(inner, true)
				table, column = table || t, column || c
			}
		}
	}
	return table, column
}

// dropsColumn finds DROP <column>, where the word COLUMN is optional, among the actions of an ALTER
// TABLE. Other actions may contain DROP as well, such as ALTER <column> DROP DEFAULT.
func dropsColumn(tokens []string) bool {
	i := 0
	if len(tokens) > 1 && tokens[0] == "if" && tokens[1] == "exists" {
		i = 2
	}
	if i < len(tokens) && tokens[i] == "only" {
		i++
	}
	for i++; i+1 < len(tokens) && tokens[i] == "."; { // schema.table
		i += 2
	}
	if i < len(tokens) && tokens[i] == "*" {
		i++
	}
	depth, start := 0, true
	for ; i < len(tokens); i++ {
		if start && tokens[i] == "drop" && i+1 < len(tokens) && tokens[i+1] != "constraint" {
			return true
		}
		switch tokens[i] {
		case "(":
			depth++
		case ")":
			depth--
		}
		start = tokens[i] == "," && depth == 0
	}
	return false
}

// unquote returns what a '...' or $tag$...$tag$ string contains
func unquote(s string) string {
	if s[0] == '\'' {
		return strings.ReplaceAll(strings.Trim(s, "'"), "''", "'")
	}
	tag := s[:strings.IndexByte(s[1:], '$')+2]
	return strings.TrimSuffix(s[len(tag):], tag)
}

// splitSQLStatements splits sql at the semicolons outside quotes, comments and parentheses
func splitSQLStatements(sql string) []string {
	var out []string
	for _, stmt := range sqlutil.SplitTopLevel(sql, ';') {
		if stmt = strings.TrimSpace(stmt); stmt != "" {
			out = append(out, stmt)
		}
	}
	return out
}
