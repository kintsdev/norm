package norm

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestQueryBuilder_Exec_ErrorWrapped(t *testing.T) {
	kn := &KintsNorm{}
	qb := (&QueryBuilder{kn: kn, exec: fakePgxExec{err: errors.New("context canceled")}}).Raw("DELETE FROM t WHERE id = ?", 1)
	if err := qb.Exec(context.Background()); err == nil {
		t.Fatalf("expected error")
	}
}

type execDel struct {
	lastSQL  string
	lastArgs []any
}

func (e *execDel) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	e.lastSQL, e.lastArgs = sql, args
	return pgconn.CommandTag{}, nil
}
func (e *execDel) Query(_ context.Context, _ string, _ ...any) (pgx.Rows, error) { return nil, nil }
func (e *execDel) QueryRow(_ context.Context, _ string, _ ...any) pgx.Row        { return errorRow{} }

func TestQueryBuilder_Delete_SQL(t *testing.T) {
	kn := &KintsNorm{}
	ex := &execDel{}
	qb := (&QueryBuilder{kn: kn, exec: ex}).Table("t").Where("id = ?", 1).WithInvalidateKeys("k1", "k2")
	_, _ = qb.Delete(context.Background())
	if ex.lastSQL == "" || len(ex.lastArgs) != 1 {
		t.Fatalf("no delete exec")
	}
	if ex.lastSQL != "UPDATE t SET deleted_at = NOW() WHERE id = $1 AND deleted_at IS NULL" {
		t.Fatalf("soft delete sql: %s", ex.lastSQL)
	}

	// Hard delete
	qb2 := (&QueryBuilder{kn: kn, exec: ex}).Table("t").Where("id = ?", 2).HardDelete()
	_, _ = qb2.Delete(context.Background())
	if ex.lastSQL != "DELETE FROM t WHERE id = $1" {
		t.Fatalf("hard delete sql: %s", ex.lastSQL)
	}
}

func TestWritesNeedACondition(t *testing.T) {
	ctx := context.Background()
	ex := &fakeExec{}
	table := func() *QueryBuilder { return (&QueryBuilder{kn: &KintsNorm{}, exec: ex}).Table("users") }
	writes := map[string]struct {
		qb  func() *QueryBuilder
		run func(*QueryBuilder) (int64, error)
		sql string
	}{
		"soft delete": {table, func(qb *QueryBuilder) (int64, error) { return qb.Delete(ctx) },
			`UPDATE users SET deleted_at = NOW() WHERE deleted_at IS NULL`},
		"hard delete": {func() *QueryBuilder { return table().HardDelete() }, func(qb *QueryBuilder) (int64, error) { return qb.Delete(ctx) },
			`DELETE FROM users`},
		"update": {func() *QueryBuilder { return table().Set("a = ?", 1) }, func(qb *QueryBuilder) (int64, error) { return qb.ExecUpdate(ctx, nil) },
			`UPDATE users SET a = $1`},
	}
	for name, w := range writes {
		ex.lastSQL = ""
		for _, qb := range []*QueryBuilder{w.qb(), w.qb().After("id", 5)} { // these writes ignore After
			var oe *ORMError
			if _, err := w.run(qb); !errors.As(err, &oe) || oe.Code != ErrCodeValidation || ex.lastSQL != "" {
				t.Errorf("%s: err %v, executed %q", name, err, ex.lastSQL)
			}
		}
		if _, err := w.run(w.qb().AllRows()); err != nil || ex.lastSQL != w.sql {
			t.Errorf("%s of all rows: err %v\ngot  %s\nwant %s", name, err, ex.lastSQL, w.sql)
		}
	}
}
