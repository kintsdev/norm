package norm

import (
	"cmp"
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	sqlutil "github.com/kintsdev/norm/internal/sqlutil"
)

// fake executer to avoid DB
type fakeExec struct {
	lastSQL  string
	lastArgs []any
	rows     [][]any
	fields   []string
	err      error
	delay    time.Duration
	tag      string // result of Exec, one row by default
}

func (f *fakeExec) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	f.lastSQL, f.lastArgs = sql, args
	time.Sleep(f.delay)
	return pgconn.NewCommandTag(cmp.Or(f.tag, "UPDATE 1")), f.err
}
func (f *fakeExec) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	f.lastSQL, f.lastArgs = sql, args
	time.Sleep(f.delay)
	if f.err != nil {
		return nil, f.err
	}
	return &fakeRows{rows: f.rows, fields: f.fields}, nil
}
func (f *fakeExec) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	f.lastSQL, f.lastArgs = sql, args
	return errorRow{err: f.err}
}

// fakeRows implements pgx.Rows on Go values
type fakeRows struct {
	pgx.Rows // panics on the methods that norm does not use
	rows     [][]any
	fields   []string
	i        int // rows read so far; the current row is i-1
}

func (r *fakeRows) Next() bool {
	r.i++
	return r.i <= len(r.rows)
}
func (r *fakeRows) Values() ([]any, error) { return r.rows[r.i-1], nil }
func (r *fakeRows) RawValues() [][]byte {
	raw := make([][]byte, len(r.fields))
	for i, v := range r.rows[r.i-1] {
		if v != nil {
			raw[i] = []byte{}
		}
	}
	return raw
}
func (r *fakeRows) Scan(dest ...any) error {
	for i, d := range dest {
		if d != nil {
			reflect.ValueOf(d).Elem().Set(reflect.ValueOf(r.rows[r.i-1][i]))
		}
	}
	return nil
}
func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription {
	out := make([]pgconn.FieldDescription, len(r.fields))
	for i, n := range r.fields {
		out[i] = pgconn.FieldDescription{Name: n}
	}
	return out
}
func (r *fakeRows) Err() error { return nil }
func (r *fakeRows) Close()     {}

func TestQuoteIdentifierAndQualified(t *testing.T) {
	if QuoteIdentifier(`a"b`) != `"a""b"` {
		t.Fatalf("quote")
	}
	if sqlutil.QuoteQualified("public.users") != `"public"."users"` {
		t.Fatalf("qualified")
	}
}

func TestBuildSelectAndFind_MapScan(t *testing.T) {
	kn := &KintsNorm{}
	qb := (&QueryBuilder{kn: kn}).Table("users").Select("id").Where("id = ?", 1).OrderBy("id ASC").Limit(1)
	sql, args := qb.buildSelect()
	if sql != "SELECT id FROM users WHERE id = $1 ORDER BY id ASC LIMIT 1" {
		t.Fatalf("sql=%s", sql)
	}
	if len(args) != 1 || args[0] != 1 {
		t.Fatalf("args")
	}

	f := &fakeExec{rows: [][]any{{int64(1)}}, fields: []string{"id"}}
	qb.exec = f
	var out []map[string]any
	if err := qb.Find(context.Background(), &out); err != nil {
		t.Fatalf("find: %v", err)
	}
	if len(out) != 1 || out[0]["id"].(int64) != 1 {
		t.Fatalf("scan map")
	}
}

func TestRawAndDelete(t *testing.T) {
	kn := &KintsNorm{}
	f := &fakeExec{}
	qb := (&QueryBuilder{kn: kn, exec: f}).Raw("DELETE FROM users WHERE id = ?", 5)
	if err := qb.Exec(context.Background()); err != nil {
		t.Fatalf("exec: %v", err)
	}
	if f.lastSQL != "DELETE FROM users WHERE id = $1" || f.lastArgs[0] != 5 {
		t.Fatalf("raw convert")
	}

	qb2 := (&QueryBuilder{kn: kn, exec: f}).Table("users").Where("id = ?", 5)
	_, _ = qb2.Delete(context.Background())
	if f.lastSQL != "UPDATE users SET deleted_at = NOW() WHERE id = $1 AND deleted_at IS NULL" {
		t.Fatalf("delete sql: %s", f.lastSQL)
	}

	// Hard delete opt-in
	qb3 := (&QueryBuilder{kn: kn, exec: f}).Table("users").Where("id = ?", 6).HardDelete()
	_, _ = qb3.Delete(context.Background())
	if f.lastSQL != "DELETE FROM users WHERE id = $1" {
		t.Fatalf("hard delete sql: %s", f.lastSQL)
	}
}

func TestKeysetPredicate(t *testing.T) {
	kn := &KintsNorm{}
	qb := (&QueryBuilder{kn: kn}).Table("t").OrderBy("id ASC").After("id", 10).Before("id", 20)
	sql, args := qb.buildSelect()
	if sql != "SELECT * FROM t WHERE \"id\" > $1 AND \"id\" < $2 ORDER BY id ASC" {
		t.Fatalf("keyset: %s", sql)
	}
	if len(args) != 2 || args[0] != 10 || args[1] != 20 {
		t.Fatalf("args")
	}
	sql2, args2 := qb.buildSelect()
	if sql2 != sql {
		t.Fatalf("second build changed sql: %s", sql2)
	}
	if len(args2) != 2 || args2[0] != 10 || args2[1] != 20 {
		t.Fatalf("second build changed args: %#v", args2)
	}
}

func TestFirstNotFoundAndLastRequiresOrder(t *testing.T) {
	kn := &KintsNorm{}
	f := &fakeExec{rows: [][]any{}, fields: []string{"id"}}
	qb := (&QueryBuilder{kn: kn, exec: f}).Table("users").Select("id").Where("id = ?", 1)
	var row map[string]any
	if err := qb.First(context.Background(), &row); err == nil {
		t.Fatalf("expected not found")
	}
	qb2 := (&QueryBuilder{kn: kn}).Table("t")
	var dest []map[string]any
	if err := qb2.Last(context.Background(), &dest); err == nil {
		t.Fatalf("expected validation error for Last without OrderBy")
	}
}

func TestRawNamed_StoresValidationError(t *testing.T) {
	kn := &KintsNorm{}
	qb := (&QueryBuilder{kn: kn}).RawNamed("select * from t where id = :id and x = :missing", map[string]any{"id": 1})
	if qb.err == nil {
		t.Fatalf("expected validation error")
	}
	f := &fakeExec{}
	qb.exec = f
	if err := qb.Exec(context.Background()); err == nil {
		t.Fatalf("expected exec to fail")
	}
	if f.lastSQL != "" {
		t.Fatalf("unexpected execution: %s", f.lastSQL)
	}
}

func TestWhereNamed_StoresValidationError(t *testing.T) {
	kn := &KintsNorm{}
	qb := (&QueryBuilder{kn: kn}).Table("users").WhereNamed("id = :missing", map[string]any{"id": 1})
	f := &fakeExec{}
	qb.exec = f
	var out []map[string]any
	if err := qb.Find(context.Background(), &out); err == nil {
		t.Fatalf("expected find to fail")
	}
	if f.lastSQL != "" {
		t.Fatalf("unexpected execution: %s", f.lastSQL)
	}
}
