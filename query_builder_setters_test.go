package norm

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestBuilderSettersAndNamed(t *testing.T) {
	kn := &KintsNorm{}
	qb := (&QueryBuilder{kn: kn}).TableQ("public.users").SelectQ("users.id", "users.name").SelectQI("na.me").
		Where("a = ?", 1).WhereNamed("b = :b AND c IN :c", map[string]any{"b": 2, "c": []int{3, 4}}).
		OrderBy("id ASC").Limit(5).Offset(10).WithCacheKey("k", 0).WithInvalidateKeys("i1", "i2")
	sql, args := qb.buildSelect()
	if sql == "" || len(args) == 0 {
		t.Fatalf("unexpected build")
	}

	// WhereCond
	qb2 := (&QueryBuilder{kn: kn}).Table("t").WhereCond(Eq("x", 1))
	if s, a := qb2.buildSelect(); s == "" || len(a) != 1 {
		t.Fatalf("wherecond")
	}

	// RawNamed success
	qb3 := (&QueryBuilder{kn: kn}).RawNamed("select * from t where id = :id", map[string]any{"id": 7})
	if qb3.raw == "" || !qb3.isRaw {
		t.Fatalf("rawn")
	}

	// UsePrimary / UseReadPool should not panic
	qb.UsePrimary()
	qb.UseReadPool()
}

func TestWherePlaceholdersFollowEarlierArgs(t *testing.T) {
	kn := &KintsNorm{}
	named := map[string]any{"n": "x", "ids": []int{3, 4}}
	newQB := func() *QueryBuilder { return (&QueryBuilder{kn: kn}).Table("t") }
	tests := []struct {
		name  string
		build func() (string, []any)
		sql   string
		args  []any
	}{
		{
			"Where then WhereNamed",
			newQB().Where("a = ?", 1).WhereNamed("(:n = '' OR b = :n) AND c IN :ids", named).Where("d = ?", 5).buildSelect,
			"SELECT * FROM t WHERE a = $1 AND (($2 = '' OR b = $2) AND c IN ($3, $4)) AND d = $5",
			[]any{1, "x", 3, 4, 5},
		},
		{
			"hand-numbered placeholders are kept",
			newQB().Where("a = $1", 1).Where("b = $2", 2).Where("c = ?", 3).buildSelect,
			"SELECT * FROM t WHERE a = $1 AND b = $2 AND c = $3",
			[]any{1, 2, 3},
		},
		{
			"keyset continues after named args",
			newQB().WhereNamed("b = :n", named).OrderBy("id ASC").After("id", 9).buildSelect,
			`SELECT * FROM t WHERE b = $1 AND "id" > $2 ORDER BY id ASC`,
			[]any{"x", 9},
		},
		{
			"update numbers WHERE after SET",
			newQB().Where("a = ?", 1).WhereNamed("b = :n", named).Set("c = ?, d = ?", 7, 8).buildUpdate,
			"UPDATE t SET c = $1, d = $2 WHERE a = $3 AND b = $4",
			[]any{7, 8, 1, "x"},
		},
		{
			"OR stays inside its own condition",
			newQB().WhereCond(Eq("tenant", 1)).WhereCond(Or(Eq("a", 2), Eq("b", 3))).After("id", 4).buildSelect,
			`SELECT * FROM t WHERE tenant = $1 AND ((a = $2) OR (b = $3)) AND "id" > $4`,
			[]any{1, 2, 3, 4},
		},
		{
			"OR in a soft delete",
			newQB().Where("a = ? or b = ?", 1, 2).buildDelete,
			"UPDATE t SET deleted_at = NOW() WHERE (a = $1 or b = $2) AND deleted_at IS NULL",
			[]any{1, 2},
		},
		{
			"OR in an update",
			newQB().Where("a = ?", 1).Where("b = ? OR c = ?", 2, 3).Set("d = ?", 4).buildUpdate,
			"UPDATE t SET d = $1 WHERE a = $2 AND (b = $3 OR c = $4)",
			[]any{4, 1, 2, 3},
		},
		{
			"hand-numbered SET",
			newQB().Where("a = ?", 1).Set("c = $1", 7).buildUpdate,
			"UPDATE t SET c = $1 WHERE a = $2",
			[]any{7, 1},
		},
		{
			"question marks that are no placeholders",
			newQB().Where("a = '?' AND b ?? ?", 1).Set("c = '?' || ?", 7).buildUpdate,
			"UPDATE t SET c = '?' || $1 WHERE a = '?' AND b ? $2",
			[]any{7, 1},
		},
		{
			"upsert numbers SET after the rows",
			newQB().Insert("a", "b").Values(1, 2).Values(3, 4).OnConflict("a").DoUpdateSet("b = ? || '?'", 5).buildInsert,
			`INSERT INTO t ("a", "b") VALUES ($1, $2), ($3, $4) ON CONFLICT ("a") DO UPDATE SET b = $5 || '?'`,
			[]any{1, 2, 3, 4, 5},
		},
		{
			"delete",
			newQB().WhereNamed("b = :n", named).Where("a = ?", 1).HardDelete().buildDelete,
			"DELETE FROM t WHERE b = $1 AND a = $2",
			[]any{"x", 1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sql, args := tt.build()
			if sql != tt.sql || !reflect.DeepEqual(args, tt.args) {
				t.Errorf("got  %s %v\nwant %s %v", sql, args, tt.sql, tt.args)
			}
		})
	}
}

func TestMissingArgumentIsAnError(t *testing.T) {
	for name, qb := range map[string]*QueryBuilder{
		"Where": (&QueryBuilder{}).Where("a = ? AND b = ?", 1),
		"Set":   (&QueryBuilder{}).Set("a = ?, b = ?", 1),
		"Raw":   (&QueryBuilder{}).Raw("SELECT ?, ?", 1),
	} {
		var oe *ORMError
		if !errors.As(qb.err, &oe) || oe.Code != ErrCodeValidation {
			t.Errorf("%s: got %v, want a validation error", name, qb.err)
		}
	}
}

func TestRawTypeCasts(t *testing.T) {
	type status string
	n := 5
	for _, tt := range []struct {
		sql  string
		args []any
		want string
	}{
		{"SELECT ? + ?", []any{1, int32(2)}, "SELECT $1::BIGINT + $2::INTEGER"},
		{"SELECT ?, ?", []any{&n, status("x")}, "SELECT $1::BIGINT, $2::TEXT"},
		{"SELECT ?::uuid, '$1', ?", []any{"a", true}, "SELECT $1::uuid, '$1', $2::BOOLEAN"},
		{"id = any(?) OR a = ?", []any{[]int64{1}, nil}, "id = any($1) OR a = $2"},
		{"? IS NULL OR ? is not null OR a = ?", []any{nil, nil, nil}, "$1::TEXT IS NULL OR $2::TEXT is not null OR a = $3"},
		{"a = ? AND b = ?", []any{time.Time{}, json.RawMessage("{}")}, "a = $1::TIMESTAMPTZ AND b = $2"},
	} {
		if got, _ := (&QueryBuilder{}).Raw(tt.sql, tt.args...).buildSelect(); got != tt.want {
			t.Errorf("got  %s\nwant %s", got, tt.want)
		}
	}
}

func TestReverseOrderBy(t *testing.T) {
	for orderBy, want := range map[string]string{
		"id":                             "id DESC",
		"id asc":                         "id DESC",
		"a DESC, b":                      "a ASC, b DESC",
		"a ASC NULLS LAST, b desc":       "a DESC NULLS FIRST, b ASC",
		"a\nDESC  NULLS\tFIRST":          "a ASC NULLS LAST",
		"coalesce(a, 'x, y') DESC, asc_": "coalesce(a, 'x, y') ASC, asc_ DESC",
		"lower(a)desc":                   "lower(a) ASC",
	} {
		f := &fakeExec{}
		_ = (&QueryBuilder{kn: &KintsNorm{}, exec: f}).Table("t").OrderBy(orderBy).Last(context.Background(), &[]map[string]any{})
		if want = "SELECT * FROM t ORDER BY " + want + " LIMIT 1"; f.lastSQL != want {
			t.Errorf("got  %s\nwant %s", f.lastSQL, want)
		}
	}
}
