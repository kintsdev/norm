package norm

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type recExecRepo struct {
	lastSQL  string
	lastArgs []any
}

func (r *recExecRepo) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	r.lastSQL, r.lastArgs = sql, args
	return pgconn.CommandTag{}, nil
}

// Satisfy dbExecuter for repository paths that do not call Query
func (r *recExecRepo) Query(_ context.Context, _ string, _ ...any) (pgx.Rows, error) { return nil, nil }
func (r *recExecRepo) QueryRow(_ context.Context, _ string, _ ...any) pgx.Row {
	return errorRow{err: nil}
}

type repUser struct {
	ID      int64  `db:"id" norm:"primary_key,auto_increment"`
	Name    string `db:"name"`
	Version int64  `db:"version" norm:"version"`
}

func TestRepository_Update_SQL(t *testing.T) {
	kn := &KintsNorm{}
	ex := &recExecRepo{}
	r := &repo[repUser]{kn: kn, exec: ex}
	_ = r.Update(context.Background(), &repUser{ID: 1, Name: "a", Version: 3})
	if ex.lastSQL != "UPDATE rep_users SET \"name\" = $1, \"version\" = \"version\" + 1 WHERE \"id\" = $2 AND \"version\" = $3" {
		t.Fatalf("sql=%s", ex.lastSQL)
	}
}

func TestRepository_Upsert_SQL(t *testing.T) {
	kn := &KintsNorm{}
	ex := &recExecRepo{}
	r := &repo[repUser]{kn: kn, exec: ex}
	_ = r.Upsert(context.Background(), &repUser{ID: 1, Name: "a"}, []string{"id"}, []string{"name"})
	if ex.lastSQL != "INSERT INTO rep_users (\"name\", \"version\") VALUES ($1, $2) ON CONFLICT (\"id\") DO UPDATE SET \"name\" = EXCLUDED.\"name\"" {
		t.Fatalf("sql=%s", ex.lastSQL)
	}
}

func TestRepository_Delete_CreateBatch(t *testing.T) {
	kn := &KintsNorm{}
	ex := &recExecRepo{}
	r := &repo[repUser]{kn: kn, exec: ex}
	_ = r.Delete(context.Background(), 1)
	if ex.lastSQL == "" {
		t.Fatalf("delete no sql")
	}
	_ = r.CreateBatch(context.Background(), []*repUser{{ID: 1, Name: "a"}, {ID: 2, Name: "b"}})
}

type upsertItem struct {
	ID        int64     `db:"id" norm:"primary_key,auto_increment"`
	Name      string    `db:"name"`
	Score     int64     `db:"score" norm:"default:-1"`
	Skipped   string    `db:"skipped" norm:"-"`
	CreatedAt time.Time `db:"created_at" norm:"default:now()"`
}

func TestRepository_Upsert_ZeroValuesWithDefault(t *testing.T) {
	const conflict = ` ON CONFLICT ("name") DO UPDATE SET `
	tests := []struct {
		name       string
		item       upsertItem
		updateCols []string
		want       string
	}{
		{"left to the database", upsertItem{Name: "a", Skipped: "s"}, []string{"name"},
			`INSERT INTO upsert_items ("name") VALUES ($1)` + conflict + `"name" = EXCLUDED."name"`},
		{"written when the caller updates the column", upsertItem{Name: "a"}, []string{"score"},
			`INSERT INTO upsert_items ("name", "score") VALUES ($1, $2)` + conflict + `"score" = EXCLUDED."score"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ex := &recExecRepo{}
			r := &repo[upsertItem]{kn: &KintsNorm{}, exec: ex}
			if err := r.Upsert(context.Background(), &tt.item, []string{"name"}, tt.updateCols); err != nil {
				t.Fatal(err)
			}
			if ex.lastSQL != tt.want {
				t.Errorf("got  %s\nwant %s", ex.lastSQL, tt.want)
			}
		})
	}
}

func TestRepository_CreateCopyFrom_UnsupportedExecutor(t *testing.T) {
	r := &repo[repUser]{kn: &KintsNorm{}, exec: &recExecRepo{}}
	_, err := r.CreateCopyFrom(context.Background(), []*repUser{{Name: "a"}}, "name")
	var oe *ORMError
	if !errors.As(err, &oe) || oe.Code != ErrCodeValidation {
		t.Fatalf("got %v, want a validation error", err)
	}
}

// rowExec records like recExecRepo but reports one affected row
type rowExec struct{ recExecRepo }

func (r *rowExec) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	_, _ = r.recExecRepo.Exec(ctx, sql, args...)
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

type hookedDoc struct {
	ID       int64  `db:"id" norm:"primary_key,auto_increment"`
	Name     string `db:"name"`
	Revision int64  `db:"version" norm:"version"`
	Note     string `db:"note" norm:"-"`

	updated int
}

func (d *hookedDoc) AfterUpdate(context.Context) error {
	d.updated++
	return nil
}

func TestRepository_Update_VersionedModel(t *testing.T) {
	const want = `UPDATE hooked_docs SET "name" = $1, "version" = "version" + 1 WHERE "id" = $2 AND "version" = $3`
	ctx := context.Background()
	var audits []AuditEntry
	kn := &KintsNorm{auditHook: AuditHookFunc(func(_ context.Context, e AuditEntry) { audits = append(audits, e) })}
	doc := &hookedDoc{ID: 1, Name: "a", Revision: 3, Note: "n"}

	ok := &rowExec{}
	if err := (&repo[hookedDoc]{kn: kn, exec: ok}).Update(ctx, doc); err != nil {
		t.Fatal(err)
	}
	if ok.lastSQL != want || !reflect.DeepEqual(ok.lastArgs, []any{"a", int64(1), int64(3)}) {
		t.Errorf("got  %s %v\nwant %s", ok.lastSQL, ok.lastArgs, want)
	}
	if doc.updated != 1 || len(audits) != 1 || audits[0].Err != nil {
		t.Errorf("hook ran %d times, audits %+v, want one of each without an error", doc.updated, audits)
	}

	// no row matched: a lock conflict, which is audited as a failure and runs no hook
	err := (&repo[hookedDoc]{kn: kn, exec: &recExecRepo{}}).Update(ctx, doc)
	var oe *ORMError
	if !errors.As(err, &oe) || oe.Code != ErrCodeTransaction {
		t.Errorf("got %v, want a lock conflict", err)
	}
	if doc.updated != 1 || len(audits) != 2 || !errors.Is(audits[1].Err, err) {
		t.Errorf("hook ran %d times, audits %+v, want no second hook and the conflict audited", doc.updated, audits)
	}
}
