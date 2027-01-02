package e2e

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	kintsnorm "github.com/kintsdev/norm"
)

// TxItem -> tx_items (negative default, DB-side timestamp default, soft delete)
type TxItem struct {
	ID        int64      `db:"id" norm:"primary_key,auto_increment"`
	Name      string     `db:"name" norm:"unique,not_null,varchar(50)"`
	Score     int64      `db:"score" norm:"not_null,default:-1"`
	CreatedAt time.Time  `db:"created_at" norm:"not_null,default:now()"`
	DeletedAt *time.Time `db:"deleted_at"`
}

var errRollback = errors.New("force rollback")

func resetTxItems(t *testing.T, ctx context.Context) {
	t.Helper()
	if err := kn.AutoMigrate(&TxItem{}); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := kn.Pool().Exec(ctx, "TRUNCATE tx_items RESTART IDENTITY"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
}

// newBreakerNorm connects with the circuit breaker on, so tx executors come wrapped.
func newBreakerNorm(t *testing.T) *kintsnorm.KintsNorm {
	t.Helper()
	db, err := kintsnorm.New(&kintsnorm.Config{
		Host:                  getenvDefault("PGHOST", "127.0.0.1"),
		Port:                  atoiPort(t, getenvDefault("PGPORT", "5432")),
		Database:              getenvDefault("PGDATABASE", "postgres"),
		Username:              getenvDefault("PGUSER", "postgres"),
		Password:              getenvDefault("PGPASSWORD", "postgres"),
		CircuitBreakerEnabled: true,
	})
	if err != nil {
		t.Fatalf("new norm: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestTxRepositoryStaysInsideTransaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	for name, db := range map[string]*kintsnorm.KintsNorm{"plain": kn, "breaker": newBreakerNorm(t)} {
		t.Run(name+"/reads see uncommitted rows", func(t *testing.T) {
			resetTxItems(t, ctx)
			err := db.Tx().WithTransaction(ctx, func(tx kintsnorm.Transaction) error {
				repo := kintsnorm.NewRepositoryWithExecutor[TxItem](db, tx.Exec())
				if err := repo.Create(ctx, &TxItem{Name: "a", Score: 5}); err != nil {
					return err
				}
				one, err := repo.FindOne(ctx, kintsnorm.Eq("name", "a"))
				if err != nil {
					t.Errorf("FindOne: %v", err)
				} else if _, err := repo.GetByID(ctx, one.ID); err != nil {
					t.Errorf("GetByID: %v", err)
				}
				if rows, err := repo.Find(ctx); err != nil || len(rows) != 1 {
					t.Errorf("Find: got %d rows, err %v", len(rows), err)
				}
				if n, err := repo.Count(ctx); err != nil || n != 1 {
					t.Errorf("Count: got %d, err %v", n, err)
				}
				page, err := repo.FindPage(ctx, kintsnorm.PageRequest{Limit: 10, OrderBy: "id ASC"})
				if err != nil || page.Total != 1 || len(page.Items) != 1 {
					t.Errorf("FindPage: got %d of %d, err %v", len(page.Items), page.Total, err)
				}
				return nil
			})
			if err != nil {
				t.Fatalf("tx: %v", err)
			}
		})

		writes := map[string]func(repo kintsnorm.Repository[TxItem]) error{
			"CreateBatch": func(repo kintsnorm.Repository[TxItem]) error {
				return repo.CreateBatch(ctx, []*TxItem{{Name: "b1", Score: 1}, {Name: "b2", Score: 2}})
			},
			"CreateCopyFrom": func(repo kintsnorm.Repository[TxItem]) error {
				_, err := repo.CreateCopyFrom(ctx, []*TxItem{{Name: "b1"}, {Name: "b2"}}, "name", "score")
				return err
			},
		}
		for op, write := range writes {
			t.Run(name+"/"+op+" follows the outer transaction", func(t *testing.T) {
				resetTxItems(t, ctx)
				repo := kintsnorm.NewRepository[TxItem](db)
				for _, step := range []struct {
					result error
					want   int64
				}{{errRollback, 0}, {nil, 2}} {
					err := db.Tx().WithTransaction(ctx, func(tx kintsnorm.Transaction) error {
						if err := write(kintsnorm.NewRepositoryWithExecutor[TxItem](db, tx.Exec())); err != nil {
							return err
						}
						return step.result
					})
					if !errors.Is(err, step.result) {
						t.Fatalf("tx: got %v, want %v", err, step.result)
					}
					if n, err := repo.Count(ctx); err != nil || n != step.want {
						t.Errorf("after tx result %v: got %d rows, want %d (err %v)", step.result, n, step.want, err)
					}
				}
			})
		}
	}
}

// A failed batch must leave the outer transaction usable, with the batch undone.
func TestCreateBatchFailureInsideTransaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resetTxItems(t, ctx)
	err := kn.Tx().WithTransaction(ctx, func(tx kintsnorm.Transaction) error {
		repo := kintsnorm.NewRepositoryWithExecutor[TxItem](kn, tx.Exec())
		if err := repo.CreateBatch(ctx, []*TxItem{{Name: "dup"}, {Name: "dup"}}); err == nil {
			t.Error("expected a unique violation")
		}
		return repo.Create(ctx, &TxItem{Name: "after"})
	})
	if err != nil {
		t.Fatalf("tx: %v", err)
	}
	rows, err := kintsnorm.NewRepository[TxItem](kn).Find(ctx)
	if err != nil || len(rows) != 1 || rows[0].Name != "after" {
		t.Fatalf("got %d rows, err %v", len(rows), err)
	}
}

func TestWhereAndWhereNamedCombined(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resetTxItems(t, ctx)
	repo := kintsnorm.NewRepository[TxItem](kn)
	if err := repo.CreateBatch(ctx, []*TxItem{{Name: "a", Score: 5}, {Name: "b", Score: 5}, {Name: "c", Score: 6}}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	named := map[string]any{"names": []string{"a", "c"}}
	var found []TxItem
	if err := kn.Model(&TxItem{}).Where("score = ?", 5).WhereNamed("name IN :names", named).Find(ctx, &found); err != nil {
		t.Fatalf("find: %v", err)
	}
	if len(found) != 1 || found[0].Name != "a" {
		t.Fatalf("find: got %+v", found)
	}
	n, err := kn.Query().Table("tx_items").Set("score = ?", 9).WhereNamed("name IN :names", named).Where("score = ?", 6).ExecUpdate(ctx, nil)
	if err != nil || n != 1 {
		t.Fatalf("update: affected %d, err %v", n, err)
	}
	n, err = kn.Query().Table("tx_items").WhereNamed("name IN :names", named).Where("score = ?", 9).HardDelete().Delete(ctx)
	if err != nil || n != 1 {
		t.Fatalf("delete: affected %d, err %v", n, err)
	}
}

func TestNegativeDefaultColumnIsWrittenAndRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resetTxItems(t, ctx)
	repo := kintsnorm.NewRepository[TxItem](kn)
	if err := repo.Create(ctx, &TxItem{Name: "set", Score: 5}); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := repo.Create(ctx, &TxItem{Name: "unset"}); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := kn.Query().Table("tx_items").InsertStruct(ctx, &struct {
		Name  string `db:"name"`
		Score int64  `db:"score" norm:"default:-1"`
	}{"struct", 7}); err != nil {
		t.Fatalf("insert struct: %v", err)
	}
	for name, want := range map[string]int64{"set": 5, "unset": -1, "struct": 7} {
		got, err := repo.FindOne(ctx, kintsnorm.Eq("name", name))
		if err != nil {
			t.Fatalf("find %s: %v", name, err)
		}
		if got.Score != want {
			t.Errorf("%s: score %d, want %d", name, got.Score, want)
		}
	}
}

func TestUpsertLeavesZeroValuesToDatabaseDefaults(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resetTxItems(t, ctx)
	repo := kintsnorm.NewRepository[TxItem](kn)
	get := func() *TxItem {
		t.Helper()
		got, err := repo.FindOne(ctx, kintsnorm.Eq("name", "u"))
		if err != nil {
			t.Fatalf("find: %v", err)
		}
		return got
	}
	if err := repo.Upsert(ctx, &TxItem{Name: "u"}, []string{"name"}, []string{"name"}); err != nil {
		t.Fatalf("upsert insert: %v", err)
	}
	got := get()
	if time.Since(got.CreatedAt).Abs() > time.Hour {
		t.Errorf("created_at = %v, want the now() default", got.CreatedAt)
	}
	if got.Score != -1 {
		t.Errorf("score = %d, want the default -1", got.Score)
	}
	// A column the caller asked to update is written even when it is zero.
	if err := repo.Upsert(ctx, &TxItem{Name: "u"}, []string{"name"}, []string{"score"}); err != nil {
		t.Fatalf("upsert update: %v", err)
	}
	if got := get(); got.Score != 0 {
		t.Errorf("score = %d, want the explicit 0", got.Score)
	}
}

// HookedItem -> hooked_items (version column under another field name, ignored field, update hooks)
type HookedItem struct {
	ID       int64  `db:"id" norm:"primary_key,auto_increment"`
	Name     string `db:"name" norm:"not_null"`
	Revision int64  `db:"version" norm:"version"`
	Note     string `db:"note" norm:"-"`

	updated int
}

func (h *HookedItem) AfterUpdate(context.Context) error {
	h.updated++
	return nil
}

func TestUpdateRunsHookAndSkipsIgnoredFields(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := kn.AutoMigrate(&HookedItem{}); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := kn.Pool().Exec(ctx, "TRUNCATE hooked_items RESTART IDENTITY"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	repo := kintsnorm.NewRepository[HookedItem](kn)
	if err := repo.Create(ctx, &HookedItem{Name: "a", Note: "n"}); err != nil {
		t.Fatalf("create: %v", err)
	}
	item := &HookedItem{ID: 1, Name: "b", Note: "n"}
	if err := repo.Update(ctx, item); err != nil {
		t.Fatalf("update: %v", err)
	}
	stale := *item
	if err := repo.Update(ctx, item); err != nil { // the entity has the new version
		t.Fatalf("second update: %v", err)
	}
	if item.updated != 2 || item.Revision != 2 {
		t.Errorf("AfterUpdate ran %d times and the version is %d, want 2 and 2", item.updated, item.Revision)
	}
	// the version moved on, so the stale entity conflicts and the hook must not run again
	var oe *kintsnorm.ORMError
	if err := repo.Update(ctx, &stale); !errors.As(err, &oe) || oe.Code != kintsnorm.ErrCodeTransaction {
		t.Errorf("stale update: got %v, want a lock conflict", err)
	}
	if stale.updated != 1 || stale.Revision != 1 {
		t.Errorf("a conflict changed the entity: %+v", stale)
	}
	n, err := kn.Query().Table("hooked_items").UpdateStructByPK(ctx, &HookedItem{ID: 1, Name: "c", Revision: 5, Note: "n"}, "id")
	if err != nil || n != 1 {
		t.Fatalf("UpdateStructByPK: affected %d, err %v", n, err)
	}
	got, err := repo.GetByID(ctx, 1)
	if err != nil || got.Name != "c" || got.Revision != 5 {
		t.Fatalf("got %+v, err %v", got, err)
	}
}

type tenantNote struct {
	TenantID  int64      `db:"tenant_id" norm:"primary_key:pk"`
	ID        int64      `db:"id" norm:"primary_key:pk"`
	Text      string     `db:"text"`
	DeletedAt *time.Time `db:"deleted_at"`
}

// The same id exists for two tenants, and every method must only reach the one it names.
func TestCompositeKeySelectsOneRow(t *testing.T) {
	db := connect(t, freshDatabase(t))
	ctx := testCtx(t)
	if err := db.AutoMigrate(&tenantNote{}); err != nil {
		t.Fatal(err)
	}
	repo := kintsnorm.NewRepository[tenantNote](db)
	if err := repo.CreateBatch(ctx, []*tenantNote{{TenantID: 1, ID: 5, Text: "one"}, {TenantID: 2, ID: 5, Text: "two"}}); err != nil {
		t.Fatal(err)
	}
	state := func() []string {
		return names(t, db, `SELECT tenant_id || ' ' || text || CASE WHEN deleted_at IS NULL THEN '' ELSE ' deleted' END FROM tenant_notes`)
	}
	id := map[string]any{"tenant_id": 2, "id": 5}
	if note, err := repo.GetByID(ctx, id); err != nil || note.Text != "two" {
		t.Errorf("got %+v, err %v", note, err)
	}
	if err := repo.UpdatePartial(ctx, id, map[string]any{"text": "zwei"}); err != nil {
		t.Error(err)
	}
	wantNames(t, state(), "1 one", "2 zwei")
	if err := repo.SoftDelete(ctx, id); err != nil {
		t.Error(err)
	}
	wantNames(t, state(), "1 one", "2 zwei deleted")
	if err := repo.Restore(ctx, id); err != nil {
		t.Error(err)
	}
	wantNames(t, state(), "1 one", "2 zwei")
	wantCode(t, repo.Delete(ctx, 5), kintsnorm.ErrCodeValidation)
	wantNames(t, state(), "1 one", "2 zwei")
	if err := repo.Delete(ctx, id); err != nil {
		t.Error(err)
	}
	wantNames(t, state(), "1 one")
	wantCode(t, repo.Delete(ctx, id), kintsnorm.ErrCodeNotFound)
}

type ticket struct {
	ID   int64   `db:"id" norm:"primary_key,auto_increment"`
	Code string  `db:"code" norm:"default:next"`
	Note string  `db:"note" norm:"default:NULL"`
	Seat *string `db:"seat" norm:"default:none"`
}

func TestCreateBatchReadsTheTextsOfEveryRow(t *testing.T) {
	db := connect(t, freshDatabase(t))
	mustExec(t, db, "CREATE SEQUENCE codes", `CREATE TABLE tickets (id bigserial PRIMARY KEY,
		code text DEFAULT 'code-' || nextval('codes'), note text, seat text DEFAULT 'none')`)
	tickets := make([]*ticket, 300)
	for i := range tickets {
		tickets[i] = &ticket{}
		if i >= 200 { // a statement with other columns
			tickets[i].Note = fmt.Sprint("note ", i)
		}
	}
	if err := kintsnorm.NewRepository[ticket](db).CreateBatch(testCtx(t), tickets); err != nil {
		t.Fatal(err)
	}
	for i, got := range tickets {
		want := &ticket{ID: int64(i + 1), Code: fmt.Sprint("code-", i+1), Seat: new("none")}
		if i >= 200 {
			want.Note = fmt.Sprint("note ", i)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("ticket %d: got %+v, want %+v", i, got, want)
		}
	}
}
