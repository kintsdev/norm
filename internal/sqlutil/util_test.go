package sqlutil

import (
	"reflect"
	"testing"
)

func TestConvertQMarks(t *testing.T) {
	tests := []struct {
		name, in, want string
		n              int
	}{
		{"numbers from start", "a = ? AND b = ?", "a = $3 AND b = $4", 2},
		{"keeps hand-written ones", "a = $1 AND b = ?", "a = $1 AND b = $3", 1},
		{"escaped operators", `a ?? ? AND b ??| ? AND c ??& ?`, `a ? $3 AND b ?| $4 AND c ?& $5`, 3},
		{"strings", `'?' = ? AND 'it''s ?' = ?`, `'?' = $3 AND 'it''s ?' = $4`, 2},
		{"escape strings", `E'\'?' = ? AND type'\' = ?`, `E'\'?' = $3 AND type'\' = $4`, 2},
		{"identifiers", `"a?""?" = ?`, `"a?""?" = $3`, 1},
		{"dollar quotes", `$$?$$ = ? AND $x$ ? $$ ? $x$ = ? AND a$b$?`, `$$?$$ = $3 AND $x$ ? $$ ? $x$ = $4 AND a$b$$5`, 3},
		{"comments", "? -- ?\n? /* ? /* ? */ ? */ ? - ? / ?", "$3 -- ?\n$4 /* ? /* ? */ ? */ $5 - $6 / $7", 5},
		{"unterminated", `? '?`, `$3 '?`, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got, n := ConvertQMarks(tt.in, 3); got != tt.want || n != tt.n {
				t.Errorf("got  %s (%d)\nwant %s (%d)", got, n, tt.want, tt.n)
			}
		})
	}
}

func TestUnescapeQMarks(t *testing.T) {
	if got := UnescapeQMarks(`a ? 'x' AND b ?? 'y' AND c = '??'`); got != `a ? 'x' AND b ? 'y' AND c = '??'` {
		t.Errorf("got %s", got)
	}
}

func TestRenumberPlaceholders(t *testing.T) {
	if got := RenumberPlaceholders(`a = $1 AND b = $12 AND c = '$1' AND d = $$ $1 $$ AND e$1 = 1`, 2); got != `a = $3 AND b = $14 AND c = '$1' AND d = $$ $1 $$ AND e$1 = 1` {
		t.Errorf("got %s", got)
	}
}

func TestIsReadOnly(t *testing.T) {
	for sql, want := range map[string]bool{
		"SELECT * FROM t WHERE updated_at > $1":                    true,
		"  (select 1) union (select 2)":                            true,
		"/* INSERT */ WITH a AS (SELECT 'delete') SELECT * FROM a": true,
		`VALUES (1)`:                                            true,
		`SELECT "update" FROM t`:                                true,
		"INSERT INTO t VALUES (1) RETURNING id":                 false,
		"WITH a AS (DELETE FROM t RETURNING *) SELECT * FROM a": false,
		"SELECT * FROM t FOR UPDATE":                            false,
		"SELECT * FROM t FOR SHARE":                             false,
		"SELECT * INTO u FROM t":                                false,
		"EXPLAIN ANALYZE UPDATE t SET a = 1":                    false,
		"CALL p()":                                              false,
		"":                                                      false,
	} {
		if got := IsReadOnly(sql); got != want {
			t.Errorf("IsReadOnly(%q) = %v", sql, got)
		}
	}
}

func TestSplitTopLevel(t *testing.T) {
	got := SplitTopLevel(`a, f(b, c), ',', "d,e" /* , */`, ',')
	if want := []string{"a", " f(b, c)", " ','", ` "d,e" /* , */`}; !reflect.DeepEqual(got, want) {
		t.Errorf("got %q want %q", got, want)
	}
}

func TestConvertNamedToPgPlaceholders_ScalarsAndReuse(t *testing.T) {
	sql := "a = :a AND b = :b AND a2 = :a"
	out, args, err := ConvertNamedToPgPlaceholders(sql, map[string]any{"a": 10, "b": "x"})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if out != "a = $1 AND b = $2 AND a2 = $1" {
		t.Fatalf("out=%q", out)
	}
	if !reflect.DeepEqual(args, []any{10, "x"}) {
		t.Fatalf("args=%v", args)
	}
}

func TestConvertNamedToPgPlaceholders_SliceAndEmpty(t *testing.T) {
	out, args, err := ConvertNamedToPgPlaceholders("id IN :ids", map[string]any{"ids": []int{1, 2, 3}})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if out != "id IN ($1, $2, $3)" {
		t.Fatalf("out=%q", out)
	}
	if !reflect.DeepEqual(args, []any{1, 2, 3}) {
		t.Fatalf("args=%v", args)
	}

	out2, args2, err := ConvertNamedToPgPlaceholders("id IN :ids", map[string]any{"ids": []int{}})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if out2 != "id IN (NULL)" || len(args2) != 0 {
		t.Fatalf("empty slice handling failed: out=%q args=%v", out2, args2)
	}
}

func TestConvertNamedToPgPlaceholders_RepeatedSliceError(t *testing.T) {
	_, _, err := ConvertNamedToPgPlaceholders("x in :ids OR y in :ids", map[string]any{"ids": []int{1, 2}})
	if err == nil {
		t.Fatalf("expected error for repeated slice name")
	}
}

func TestConvertNamedToPgPlaceholders_IgnoreQuotesAndCast(t *testing.T) {
	out, args, err := ConvertNamedToPgPlaceholders(`note = ':name' AND x::text = :x AND ":a" = E'\':b' -- :c`, map[string]any{"x": 7})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if out != `note = ':name' AND x::text = $1 AND ":a" = E'\':b' -- :c` {
		t.Fatalf("out=%q", out)
	}
	if len(args) != 1 || args[0] != 7 {
		t.Fatalf("args=%v", args)
	}
}

func TestConvertNamedToPgPlaceholders_MissingParam(t *testing.T) {
	_, _, err := ConvertNamedToPgPlaceholders("x = :missing", map[string]any{"x": 1})
	if err == nil {
		t.Fatalf("expected error for missing param")
	}
}

func TestIsSliceButNotBytes(t *testing.T) {
	if !isSliceButNotBytes([]int{1}) {
		t.Fatalf("want true for []int")
	}
	if isSliceButNotBytes([]byte("a")) {
		t.Fatalf("want false for []byte")
	}
	if isSliceButNotBytes(5) {
		t.Fatalf("want false for scalar")
	}
}
