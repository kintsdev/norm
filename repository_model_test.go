package norm

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// account chooses its table and its key, and has an identity column that is not the key
type account struct {
	Code      string     `db:"code" norm:"primary_key"`
	Seq       int64      `db:"seq" norm:"auto_increment"`
	Name      string     `db:"name"`
	Deleted   *time.Time `db:"deleted_at"`
	UpdatedAt time.Time  `db:"updated_at" norm:"on_update:now()"`
}

func (*account) TableName() string { return "Accounts" }

type tenantItem struct {
	TenantID int64  `db:"tenant_id" norm:"primary_key:pk"`
	ID       int64  `db:"id" norm:"primary_key:pk"`
	Name     string `db:"name"`
}

func TestRepository_SQLFollowsTheModel(t *testing.T) {
	ctx := context.Background()
	ex := &fakeExec{}
	accounts := NewRepositoryWithExecutor[account](&KintsNorm{}, ex)
	items := NewRepositoryWithExecutor[tenantItem](&KintsNorm{}, ex)
	entity := &account{Code: "a", Name: "n"}
	tests := []struct {
		name string
		call func() error
		want string
		args []any
	}{
		{"Create", func() error { return accounts.Create(ctx, entity) },
			`INSERT INTO "Accounts" ("code", "name", "deleted_at", "updated_at") VALUES ($1, $2, $3, $4) RETURNING "seq"`,
			[]any{"a", "n", (*time.Time)(nil), time.Time{}}},
		{"GetByID", func() error { _, err := accounts.GetByID(ctx, "a"); return err },
			`SELECT * FROM "Accounts" WHERE "code" = $1 AND deleted_at IS NULL LIMIT 1`, []any{"a"}},
		{"Update", func() error { return accounts.Update(ctx, entity) },
			`UPDATE "Accounts" SET "seq" = $1, "name" = $2, "deleted_at" = $3, "updated_at" = NOW() WHERE "code" = $4`,
			[]any{int64(0), "n", (*time.Time)(nil), "a"}},
		{"UpdatePartial", func() error { return accounts.UpdatePartial(ctx, "a", map[string]any{"seq": 1, "name": "b"}) },
			`UPDATE "Accounts" SET "name" = $1, "seq" = $2, "updated_at" = NOW() WHERE "code" = $3`, []any{"b", 1, "a"}},
		{"UpdatePartial without fields", func() error { return accounts.UpdatePartial(ctx, "a", nil) },
			`UPDATE "Accounts" SET "updated_at" = NOW() WHERE "code" = $1`, []any{"a"}},
		{"Delete", func() error { return accounts.Delete(ctx, "a") }, `DELETE FROM "Accounts" WHERE "code" = $1`, []any{"a"}},
		{"SoftDelete", func() error { return accounts.SoftDelete(ctx, "a") },
			`UPDATE "Accounts" SET deleted_at = NOW() WHERE "code" = $1`, []any{"a"}},
		{"Restore", func() error { return accounts.Restore(ctx, "a") },
			`UPDATE "Accounts" SET deleted_at = NULL WHERE "code" = $1`, []any{"a"}},
		{"Exists", func() error { _, err := accounts.OnlyTrashed().Exists(ctx, Eq("name", "n")); return err },
			`SELECT 1 FROM "Accounts" WHERE name = $1 AND deleted_at IS NOT NULL LIMIT 1`, []any{"n"}},
		{"Count", func() error { _, err := accounts.WithTrashed().Count(ctx); return err }, `SELECT COUNT(*) FROM "Accounts"`, []any{}},
		{"Update with a composite key", func() error { return items.Update(ctx, &tenantItem{TenantID: 1, ID: 2, Name: "n"}) },
			`UPDATE tenant_items SET "name" = $1 WHERE "tenant_id" = $2 AND "id" = $3`, []any{"n", int64(1), int64(2)}},
		{"Model", func() error {
			return (&QueryBuilder{kn: &KintsNorm{}, exec: ex}).Model(account{}).Find(ctx, &[]account{})
		}, `SELECT * FROM "Accounts" WHERE deleted_at IS NULL`, []any{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ex.lastSQL, ex.lastArgs = "", nil
			var oe *ORMError
			if err := tt.call(); err != nil && (!errors.As(err, &oe) || oe.Code != ErrCodeNotFound) {
				t.Fatal(err)
			}
			if ex.lastSQL != tt.want || len(ex.lastArgs)+len(tt.args) > 0 && !reflect.DeepEqual(ex.lastArgs, tt.args) {
				t.Errorf("got  %s %v\nwant %s %v", ex.lastSQL, ex.lastArgs, tt.want, tt.args)
			}
		})
	}
}

func TestUnusableModelsAreErrors(t *testing.T) {
	ctx := context.Background()
	ex := &fakeExec{}
	kn := &KintsNorm{}
	maps := (&txImpl{kn: kn}).Repository()
	users := NewRepositoryWithExecutor[rUser](kn, ex)
	qb := func() *QueryBuilder { return (&QueryBuilder{kn: kn, exec: ex}).Table("t") }
	entity := map[string]any{"a": 1}
	second := func(_ any, err error) error { return err }
	for name, err := range map[string]error{
		"map Create":         maps.Create(ctx, &entity),
		"map CreateBatch":    maps.CreateBatch(ctx, []*map[string]any{&entity}),
		"map GetByID":        second(maps.GetByID(ctx, 1)),
		"map Update":         maps.Update(ctx, &entity),
		"map UpdatePartial":  maps.UpdatePartial(ctx, 1, entity),
		"map Delete":         maps.Delete(ctx, 1),
		"map SoftDelete":     maps.SoftDelete(ctx, 1),
		"map SoftDeleteAll":  second(maps.SoftDeleteAll(ctx)),
		"map Restore":        maps.Restore(ctx, 1),
		"map PurgeTrashed":   second(maps.PurgeTrashed(ctx)),
		"map Find":           second(maps.Find(ctx)),
		"map FindOne":        second(maps.FindOne(ctx)),
		"map Count":          second(maps.Count(ctx)),
		"map Exists":         second(maps.Exists(ctx)),
		"map FindPage":       second(maps.FindPage(ctx, PageRequest{})),
		"map CreateCopyFrom": second(maps.CreateCopyFrom(ctx, nil)),
		"map Upsert":         maps.Upsert(ctx, &entity, nil, nil),
		"map Model":          qb().Model(entity).Find(ctx, &[]map[string]any{}),
		"nil Create":         users.Create(ctx, nil),
		"nil CreateBatch":    users.CreateBatch(ctx, []*rUser{nil}),
		"nil Update":         users.Update(ctx, nil),
		"nil Upsert":         users.Upsert(ctx, nil, nil, nil),
		"nil CopyFrom":       second(users.CreateCopyFrom(ctx, []*rUser{nil}, "name")),
		"nil InsertStruct":   second(qb().InsertStruct(ctx, nil)),
		"nil UpdateStruct":   second(qb().UpdateStructByPK(ctx, (*rUser)(nil), "id")),
		"Find into a value":  qb().Find(ctx, []rUser{}),
		"Find into ints":     qb().Find(ctx, &[]int{}),
		"Find into times":    qb().Find(ctx, &[]time.Time{}),
		"Find into nil":      qb().Find(ctx, nil),
		"First into nil":     qb().First(ctx, (*rUser)(nil)),
	} {
		var oe *ORMError
		if !errors.As(err, &oe) || oe.Code != ErrCodeValidation {
			t.Errorf("%s: got %v, want a validation error", name, err)
		}
	}
	if ex.lastSQL != "" {
		t.Errorf("executed %s", ex.lastSQL)
	}
}

func TestInsertStruct_LeavesZeroKeyToTheDatabase(t *testing.T) {
	ex := &fakeExec{}
	qb := (&QueryBuilder{kn: &KintsNorm{}, exec: ex}).Table("users")
	if _, err := qb.InsertStruct(context.Background(), qUser{Name: "a", Email: "e"}); err != nil {
		t.Fatal(err)
	}
	if want := `INSERT INTO users ("name", "email") VALUES ($1, $2)`; ex.lastSQL != want {
		t.Errorf("got  %s\nwant %s", ex.lastSQL, want)
	}
}

func TestEveryWriteIsAudited(t *testing.T) {
	ctx := context.Background()
	entity := &account{Code: "a", Name: "n"}
	calls := map[string]struct {
		action AuditAction
		call   func(Repository[account]) error
	}{
		"Create":        {AuditActionCreate, func(r Repository[account]) error { return r.Create(ctx, entity) }},
		"Update":        {AuditActionUpdate, func(r Repository[account]) error { return r.Update(ctx, entity) }},
		"UpdatePartial": {AuditActionUpdate, func(r Repository[account]) error { return r.UpdatePartial(ctx, "a", map[string]any{"name": "b"}) }},
		"Upsert":        {AuditActionUpsert, func(r Repository[account]) error { return r.Upsert(ctx, entity, []string{"code"}, []string{"name"}) }},
		"Delete":        {AuditActionDelete, func(r Repository[account]) error { return r.Delete(ctx, "a") }},
		"SoftDelete":    {AuditActionSoftDelete, func(r Repository[account]) error { return r.SoftDelete(ctx, "a") }},
		"SoftDeleteAll": {AuditActionSoftDelete, func(r Repository[account]) error { _, err := r.SoftDeleteAll(ctx); return err }},
		"Restore":       {AuditActionRestore, func(r Repository[account]) error { return r.Restore(ctx, "a") }},
		"PurgeTrashed":  {AuditActionPurge, func(r Repository[account]) error { _, err := r.PurgeTrashed(ctx); return err }},
	}
	for name, c := range calls {
		for _, cause := range []error{nil, &pgconn.PgError{Code: "23505"}} {
			var audits []AuditEntry
			kn := &KintsNorm{auditHook: AuditHookFunc(func(_ context.Context, e AuditEntry) { audits = append(audits, e) })}
			err := c.call(NewRepositoryWithExecutor[account](kn, &fakeExec{err: cause}))
			if !errors.Is(err, cause) {
				t.Errorf("%s: got error %v, want %v", name, err, cause)
			}
			if len(audits) != 1 || audits[0].Action != c.action || audits[0].Table != "Accounts" || !errors.Is(audits[0].Err, cause) {
				t.Errorf("%s with error %v: audits %+v", name, cause, audits)
			}
			var oe *ORMError
			if cause != nil && (!errors.As(err, &oe) || oe.Code != ErrCodeDuplicate) {
				t.Errorf("%s: %v is not a duplicate-key ORMError", name, err)
			}
		}
	}
}

func TestWritesOfAMissingRow(t *testing.T) {
	type note struct {
		ID        int64      `db:"id" norm:"primary_key,auto_increment"`
		Text      string     `db:"text"`
		DeletedAt *time.Time `db:"deleted_at"`
	}
	ctx := context.Background()
	var audited []error
	kn := &KintsNorm{auditHook: AuditHookFunc(func(_ context.Context, e AuditEntry) { audited = append(audited, e.Err) })}
	repo := NewRepositoryWithExecutor[note](kn, &fakeExec{tag: "UPDATE 0"})
	for name, err := range map[string]error{
		"Update":        repo.Update(ctx, &note{ID: 1}),
		"UpdatePartial": repo.UpdatePartial(ctx, 1, map[string]any{"text": "b"}),
		"Delete":        repo.Delete(ctx, 1),
		"SoftDelete":    repo.SoftDelete(ctx, 1),
		"Restore":       repo.Restore(ctx, 1),
	} {
		var oe *ORMError
		if !errors.As(err, &oe) || oe.Code != ErrCodeNotFound {
			t.Errorf("%s: got %v, want not found", name, err)
		}
	}
	if len(audited) != 5 || slices.Contains(audited, nil) {
		t.Errorf("audited %v", audited)
	}
	// these may well find nothing to do
	if _, err := repo.SoftDeleteAll(ctx); err != nil {
		t.Errorf("SoftDeleteAll: %v", err)
	}
	if _, err := repo.PurgeTrashed(ctx); err != nil {
		t.Errorf("PurgeTrashed: %v", err)
	}
}

func TestBatchInserts(t *testing.T) {
	type note struct {
		ID   int64  `db:"id" norm:"primary_key,auto_increment"`
		Text string `db:"text"`
		Tag  string `db:"tag" norm:"default:'none'"`
	}
	batch := func(tags ...string) []batchInsert {
		values := make([]reflect.Value, len(tags))
		for i, tag := range tags {
			values[i] = reflect.ValueOf(&note{Text: "t", Tag: tag}).Elem()
		}
		return (&repo[note]{}).batchInserts(values)
	}
	got := batch("", "", "", "x", "y", "")
	want := []struct {
		from, to int
		query    string
	}{
		{0, 2, `INSERT INTO notes ("text") VALUES ($1), ($2) RETURNING "id", "tag"`},
		{2, 3, `INSERT INTO notes ("text") VALUES ($1) RETURNING "id", "tag"`},
		{3, 5, `INSERT INTO notes ("text", "tag") VALUES ($1, $2), ($3, $4) RETURNING "id"`},
		{5, 6, `INSERT INTO notes ("text") VALUES ($1) RETURNING "id", "tag"`},
	}
	if len(got) != len(want) {
		t.Fatalf("%d statements, want %d", len(got), len(want))
	}
	for i, w := range want {
		if got[i].from != w.from || got[i].to != w.to || got[i].query != w.query {
			t.Errorf("got  %d..%d %s\nwant %d..%d %s", got[i].from, got[i].to, got[i].query, w.from, w.to, w.query)
		}
	}
	if !reflect.DeepEqual(got[2].args, []any{"t", "x", "t", "y"}) {
		t.Errorf("args %v", got[2].args)
	}

	var sizes []int
	for _, insert := range batch(make([]string, 300)...) {
		sizes = append(sizes, insert.to-insert.from)
	}
	if !reflect.DeepEqual(sizes, []int{128, 128, 32, 8, 4}) {
		t.Errorf("300 rows are split into %v", sizes)
	}
}
