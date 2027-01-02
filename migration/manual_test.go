package migration

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSafetyGate(t *testing.T) {
	const table, column = "DROP TABLE blocked by safety gate", "DROP COLUMN blocked by safety gate"
	cases := []struct{ name, sql, blocked string }{
		{"plain table", `DROP TABLE t`, table},
		{"lower case, if exists", "drop\n\ttable if exists t", table},
		{"comment line before it", "-- remove it\nDROP TABLE t", table},
		{"comment inside it", `DROP /* the */ TABLE t`, table},
		{"second statement", `SELECT 1; DROP TABLE t;`, table},
		{"after a semicolon in a string", `SELECT ';'; DROP TABLE t`, table},
		{"DO block", `DO $$ BEGIN DROP TABLE t; END $$`, table},
		{"DO block with a tag and EXECUTE", `DO LANGUAGE plpgsql $x$ BEGIN EXECUTE format('DROP TABLE %I', 't'); END $x$`, table},
		{"DO block as a string", `DO 'BEGIN EXECUTE ''DROP TABLE t''; END'`, table},

		{"column", `ALTER TABLE t DROP COLUMN c`, column},
		{"column on a new line", "ALTER TABLE t\n\tDROP\n\tCOLUMN c", column},
		{"without the word COLUMN", `ALTER TABLE t DROP c`, column},
		{"without COLUMN, if exists", `ALTER TABLE IF EXISTS ONLY public.t DROP IF EXISTS "c" CASCADE`, column},
		{"second action", `ALTER TABLE t ADD CHECK (a IN (1, 2)), DROP c`, column},
		{"table named alter", `ALTER TABLE alter DROP c`, column},
		{"descendants", `ALTER TABLE t * DROP c`, column},
		{"column in a DO block", `DO $$ BEGIN IF true THEN ALTER TABLE t DROP c; END IF; END $$`, column},

		{"index", `DROP INDEX i`, ""},
		{"constraint", `ALTER TABLE t DROP CONSTRAINT c`, ""},
		{"default", `ALTER TABLE t ALTER COLUMN c DROP DEFAULT, ALTER d DROP NOT NULL`, ""},
		{"only a comment", "-- DROP TABLE t\n/* ALTER TABLE t DROP COLUMN c */ SELECT 1", ""},
		{"only a string", `COMMENT ON TABLE t IS 'use DROP TABLE t; to remove it'`, ""},
		{"a quoted name", `ALTER TABLE t RENAME COLUMN "drop column" TO c`, ""},
		{"a function body", `CREATE FUNCTION f() RETURNS void LANGUAGE sql AS $$ DROP TABLE t $$`, ""},
		{"a placeholder in a DO block", `DO $$ BEGIN PERFORM $1; END $$`, ""},
		{"incomplete", `ALTER TABLE`, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := ManualOptions{}.check(c.sql)
			if c.blocked == "" && err != nil || c.blocked != "" && (err == nil || !strings.HasPrefix(err.Error(), c.blocked)) {
				t.Errorf("got %v, want %q", err, c.blocked)
			}
			if err := (ManualOptions{AllowTableDrop: true, AllowColumnDrop: true}).check(c.sql); err != nil {
				t.Errorf("blocked although allowed: %v", err)
			}
		})
	}
	if (ManualOptions{AllowTableDrop: true}).check(`ALTER TABLE t DROP c`) == nil || (ManualOptions{AllowColumnDrop: true}).check(`DROP TABLE t`) == nil {
		t.Errorf("one option must not allow the other drop")
	}
}

func writeFiles(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, sql := range files {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(sql), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestLoadMigrationPairs(t *testing.T) {
	pairs, err := loadMigrationPairs(writeFiles(t, map[string]string{
		"0010_b.up.sql": "b", "0002_a.up.sql": "a", "down/0002_a.down.sql": "undo a", "README.md": "x", "0003_x.sql": "x",
	}))
	if err != nil || len(pairs) != 2 {
		t.Fatalf("pairs=%+v err=%v", pairs, err)
	}
	if a := pairs[0]; a.version != 2 || a.up.sql != "a" || a.down.sql != "undo a" {
		t.Errorf("first pair: %+v", a)
	}
	if b := pairs[1]; b.version != 10 || b.up.sql != "b" || !b.down.isEmpty() {
		t.Errorf("second pair: %+v", b)
	}
}

func TestLoadMigrationPairs_Errors(t *testing.T) {
	cases := map[string]struct {
		files map[string]string
		want  []string
	}{
		"same version twice": {
			map[string]string{"0001_a.up.sql": "a", "1_b.up.sql": "b"},
			[]string{"two up migrations have version 1", "0001_a.up.sql", "1_b.up.sql"},
		},
		"same empty down twice": {
			map[string]string{"1_a.down.sql": "", "1_b.down.sql": ""},
			[]string{"two down migrations have version 1"},
		},
		"version too large": {
			map[string]string{"99999999999999999999_a.up.sql": "a"},
			[]string{"99999999999999999999_a.up.sql", "out of range"},
		},
	}
	for name, c := range cases {
		_, err := loadMigrationPairs(writeFiles(t, c.files))
		for _, want := range c.want {
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("%s: got %v, want %q in it", name, err, want)
			}
		}
	}
	if _, err := loadMigrationPairs(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Errorf("missing directory: no error")
	}
}
