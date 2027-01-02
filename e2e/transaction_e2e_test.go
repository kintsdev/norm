package e2e

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	kintsnorm "github.com/kintsdev/norm"
)

// A transaction must give its connection back however its function ends.
func TestTransactionFunctionThatNeverReturns(t *testing.T) {
	ctx := testCtx(t)
	resetTxItems(t, ctx)
	cfg := baseConfig(t)
	cfg.MaxConnections = 1
	db := connect(t, cfg)
	insertThen := func(end func()) func(kintsnorm.Transaction) error {
		return func(tx kintsnorm.Transaction) error {
			if err := kintsnorm.NewRepositoryWithExecutor[TxItem](db, tx.Exec()).Create(ctx, &TxItem{Name: "lost"}); err != nil {
				t.Errorf("create: %v", err)
			}
			end()
			return nil
		}
	}
	runs := map[string]func(fn func(kintsnorm.Transaction) error) error{
		"WithTransaction": func(fn func(kintsnorm.Transaction) error) error { return db.Tx().WithTransaction(ctx, fn) },
		"WithRLS": func(fn func(kintsnorm.Transaction) error) error {
			return db.WithRLS(ctx, kintsnorm.RLSContext{SessionVars: map[string]string{"app.tenant": "1"}}, fn)
		},
	}
	for name, run := range runs {
		t.Run(name, func(t *testing.T) {
			func() {
				defer func() {
					if recover() != "boom" {
						t.Error("the panic did not reach the caller")
					}
				}()
				_ = run(insertThen(func() { panic("boom") }))
			}()
			var wg sync.WaitGroup
			wg.Go(func() { _ = run(insertThen(runtime.Goexit)) })
			wg.Wait()

			short, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			n, err := kintsnorm.NewRepository[TxItem](db).Count(short)
			if err != nil || n != 0 {
				t.Errorf("got %d rows, err %v, want a free connection and no rows", n, err)
			}
		})
	}
}

func TestCommitErrorsAreWrapped(t *testing.T) {
	mustExec(t, kn, "DROP TABLE IF EXISTS deferred_refs, deferred_targets", "CREATE TABLE deferred_targets(id BIGINT PRIMARY KEY)",
		"CREATE TABLE deferred_refs(id BIGINT REFERENCES deferred_targets(id) DEFERRABLE INITIALLY DEFERRED)")
	err := kn.Tx().WithTransaction(testCtx(t), func(tx kintsnorm.Transaction) error {
		return tx.Query().Raw("INSERT INTO deferred_refs VALUES (1)").Exec(testCtx(t))
	})
	wantCode(t, err, kintsnorm.ErrCodeConstraint)
}

func TestTransactionBuilderStaysOnTheTransaction(t *testing.T) {
	ctx := testCtx(t)
	resetTxItems(t, ctx)
	cfg := baseConfig(t)
	cfg.ReadOnlyConnString = readOnlyReplica(cfg)
	db := connect(t, cfg)
	err := db.Tx().WithTransaction(ctx, func(tx kintsnorm.Transaction) error {
		if _, err := tx.Query().Table("tx_items").Insert("name").Values("own").ExecInsert(ctx, nil); err != nil {
			return err
		}
		for name, qb := range map[string]*kintsnorm.QueryBuilder{
			"default": tx.Query(), "UsePrimary": tx.Query().UsePrimary(), "UseReadPool": tx.Query().UseReadPool(),
		} {
			var rows []map[string]any
			if err := qb.Table("tx_items").Find(ctx, &rows); err != nil || len(rows) != 1 {
				t.Errorf("%s: got %d rows, err %v, want the uncommitted one", name, len(rows), err)
			}
		}
		return errors.New("roll back")
	})
	if err == nil || err.Error() != "roll back" {
		t.Errorf("got %v", err)
	}
}

// RlsNote -> rls_notes
type RlsNote struct {
	ID     int64  `db:"id" norm:"primary_key,auto_increment"`
	Tenant string `db:"tenant" norm:"not_null"`
	Body   string `db:"body" norm:"not_null"`
}

func TestRowLevelSecurity(t *testing.T) {
	ctx := testCtx(t)
	if err := kn.AutoMigrate(&RlsNote{}); err != nil {
		t.Fatal(err)
	}
	mustExec(t, kn,
		"DO $$ BEGIN CREATE ROLE norm_e2e_tenant; EXCEPTION WHEN duplicate_object THEN NULL; END $$",
		"GRANT USAGE ON SCHEMA public TO norm_e2e_tenant",
		"GRANT SELECT, INSERT, UPDATE, DELETE ON rls_notes TO norm_e2e_tenant",
		"ALTER TABLE rls_notes ENABLE ROW LEVEL SECURITY",
		"DROP POLICY IF EXISTS tenant ON rls_notes",
		"CREATE POLICY tenant ON rls_notes USING (tenant = current_setting('app.tenant', true))",
		"TRUNCATE rls_notes RESTART IDENTITY",
		"INSERT INTO rls_notes(tenant, body) VALUES ('a','a1'), ('a','a2'), ('b','b1')",
	)
	t.Cleanup(func() {
		mustExec(t, kn, "DROP TABLE rls_notes", "DROP OWNED BY norm_e2e_tenant", "DROP ROLE norm_e2e_tenant")
	})
	cfg := baseConfig(t)
	cfg.MaxConnections = 1
	cfg.ReadOnlyConnString = readOnlyReplica(cfg)
	db := connect(t, cfg)
	tenant := kintsnorm.RLSContext{Role: "norm_e2e_tenant", SessionVars: map[string]string{"app.tenant": "a"}}

	err := db.WithRLS(ctx, tenant, func(tx kintsnorm.Transaction) error {
		repo := kintsnorm.NewRepositoryWithExecutor[RlsNote](db, tx.Exec())
		if notes, err := repo.Find(ctx); err != nil || len(notes) != 2 {
			t.Errorf("Find: got %d notes, err %v, want the 2 of tenant a", len(notes), err)
		}
		if n, err := repo.Count(ctx); err != nil || n != 2 {
			t.Errorf("Count: got %d, err %v, want 2", n, err)
		}
		if page, err := repo.FindPage(ctx, kintsnorm.PageRequest{Limit: 10}); err != nil || page.Total != 2 || len(page.Items) != 2 {
			t.Errorf("FindPage: got %+v, err %v, want 2", page, err)
		}
		_, err := repo.GetByID(ctx, 3)
		wantCode(t, err, kintsnorm.ErrCodeNotFound)
		for name, qb := range map[string]*kintsnorm.QueryBuilder{"primary": tx.Query().UsePrimary(), "read pool": tx.Query().UseReadPool()} {
			var rows []map[string]any
			if err := qb.Table("rls_notes").Find(ctx, &rows); err != nil || len(rows) != 2 {
				t.Errorf("%s: got %d rows, err %v, want 2", name, len(rows), err)
			}
		}
		return repo.Create(ctx, &RlsNote{Tenant: "a", Body: "a3"})
	})
	if err != nil {
		t.Errorf("own tenant: %v", err)
	}
	err = db.WithRLS(ctx, tenant, func(tx kintsnorm.Transaction) error {
		return kintsnorm.NewRepositoryWithExecutor[RlsNote](db, tx.Exec()).Create(ctx, &RlsNote{Tenant: "b", Body: "forged"})
	})
	if err == nil {
		t.Error("wrote a row of another tenant")
	}
	// the single connection must have its old role and setting back
	if role := queryOne[string](t, db, "SELECT current_user || ':' || coalesce(current_setting('app.tenant', true), '')"); role != cfg.Username+":" {
		t.Errorf("session after WithRLS: %s", role)
	}
	if n := queryOne[int64](t, db, "SELECT count(*) FROM rls_notes"); n != 4 {
		t.Errorf("%d notes, want 4", n)
	}

	err = db.WithRLS(ctx, kintsnorm.RLSContext{Role: "no_such_role"}, func(kintsnorm.Transaction) error { t.Error("ran without the role"); return nil })
	wantCode(t, err, kintsnorm.ErrCodeInternal)
	err = db.WithRLS(ctx, kintsnorm.RLSContext{SessionVars: map[string]string{"no_such_setting": "x"}}, func(kintsnorm.Transaction) error { t.Error("ran without the setting"); return nil })
	wantCode(t, err, kintsnorm.ErrCodeInternal)
}

func TestCacheAndTransactions(t *testing.T) {
	ctx := testCtx(t)
	resetTxItems(t, ctx)
	cache := newMemCache()
	db := connect(t, baseConfig(t), kintsnorm.WithCache(cache))
	names := func(qb *kintsnorm.QueryBuilder) int {
		t.Helper()
		var rows []map[string]any
		if err := qb.Table("tx_items").Select("name").WithCacheKey("items", time.Minute).Find(ctx, &rows); err != nil {
			t.Error(err)
		}
		return len(rows)
	}
	insert := func(tx kintsnorm.Transaction, name string) {
		t.Helper()
		if _, err := tx.Query().Table("tx_items").Insert("name").Values(name).WithInvalidateKeys("items").ExecInsert(ctx, nil); err != nil {
			t.Error(err)
		}
	}
	rollback := errors.New("roll back")

	_ = db.Tx().WithTransaction(ctx, func(tx kintsnorm.Transaction) error {
		insert(tx, "never committed")
		if n := names(tx.Query()); n != 1 {
			t.Errorf("the transaction sees %d of its own rows, want 1", n)
		}
		return rollback
	})
	if n := names(db.Query()); n != 0 {
		t.Errorf("%d rows of a rolled-back transaction came from the cache", n)
	}

	err := db.Tx().WithTransaction(ctx, func(tx kintsnorm.Transaction) error {
		insert(tx, "committed")
		if _, ok, _ := cache.Get(ctx, "items"); !ok {
			t.Error("the key was dropped before the commit, so another reader can cache the old rows again")
		}
		if n := names(tx.Query()); n != 1 {
			t.Errorf("the transaction sees %d rows, want its own instead of the cached 0", n)
		}
		return nil
	})
	if err != nil {
		t.Error(err)
	}
	if n := names(db.Query()); n != 1 {
		t.Errorf("got %d rows after the commit, want 1", n)
	}
}

func TestCacheReturnsWhatTheDatabaseReturned(t *testing.T) {
	ctx := testCtx(t)
	db := connect(t, baseConfig(t), kintsnorm.WithCache(newMemCache()))
	read := func(rows *[]map[string]any) {
		t.Helper()
		err := db.Query().Raw("SELECT 9223372036854775807::bigint AS id, 5::float8 AS ratio, 'x' AS name, NULL AS missing").
			WithCacheKey("big", time.Minute).Find(ctx, rows)
		if err != nil {
			t.Error(err)
		}
	}
	want := map[string]any{"id": int64(math.MaxInt64), "ratio": float64(5), "name": "x", "missing": nil}
	rows := []map[string]any{{"already": "there"}}
	read(&rows)
	read(&rows)
	if len(rows) != 3 || !reflect.DeepEqual(rows[1], want) || !reflect.DeepEqual(rows[2], want) {
		t.Errorf("got  %v\nwant one old row and twice %v", rows, want)
	}
}

func TestCachedRawFirstKeepsAllRowsForFind(t *testing.T) {
	ctx := testCtx(t)
	db := connect(t, baseConfig(t), kintsnorm.WithCache(newMemCache()))
	query := func() *kintsnorm.QueryBuilder {
		return db.Query().Raw("SELECT * FROM generate_series(1, 3) AS n").WithCacheKey("series", time.Minute)
	}
	var first, all []map[string]any
	if err := query().First(ctx, &first); err != nil || len(first) != 1 {
		t.Errorf("First: %v, err %v, want one row", first, err)
	}
	if err := query().Find(ctx, &all); err != nil || len(all) != 3 {
		t.Errorf("Find: %v, err %v, want three rows", all, err)
	}
}

func TestRetryInTransactionKeepsTheFirstError(t *testing.T) {
	ctx := testCtx(t)
	resetTxItems(t, ctx)
	cfg := baseConfig(t)
	cfg.RetryAttempts = 3
	db := connect(t, cfg)
	mustExec(t, db, "INSERT INTO tx_items(name) VALUES ('dup')")
	err := db.Tx().WithTransaction(ctx, func(tx kintsnorm.Transaction) error {
		return kintsnorm.NewRepositoryWithExecutor[TxItem](db, tx.Exec()).Create(ctx, &TxItem{Name: "dup"})
	})
	wantCode(t, err, kintsnorm.ErrCodeDuplicate)
}

func TestCreateIsRetriedAfterALostConnection(t *testing.T) {
	ctx := testCtx(t)
	resetTxItems(t, ctx)
	cfg := baseConfig(t)
	cfg.MaxConnections = 1
	cfg.RetryAttempts = 3
	db := connect(t, cfg)
	pid := queryOne[int64](t, db, "SELECT pg_backend_pid()")
	mustExec(t, kn, fmt.Sprintf("SELECT pg_terminate_backend(%d)", pid))
	if err := kintsnorm.NewRepository[TxItem](db).Create(ctx, &TxItem{Name: "again"}); err != nil {
		t.Errorf("create: %v", err)
	}
	if n := queryOne[int64](t, kn, "SELECT count(*) FROM tx_items"); n != 1 {
		t.Errorf("%d rows, want 1", n)
	}
}

func TestBreakerIgnoresRejectedStatements(t *testing.T) {
	ctx := testCtx(t)
	resetTxItems(t, ctx)
	db := newBreakerNorm(t)
	mustExec(t, db, "INSERT INTO tx_items(name) VALUES ('dup')")
	repo := kintsnorm.NewRepository[TxItem](db)
	for range 12 {
		wantCode(t, repo.Create(ctx, &TxItem{Name: "dup"}), kintsnorm.ErrCodeDuplicate)
		wantCode(t, repo.CreateBatch(ctx, []*TxItem{{Name: "dup"}}), kintsnorm.ErrCodeDuplicate)
	}
	if n, err := repo.Count(ctx); err != nil || n != 1 {
		t.Errorf("got %d, err %v, want a closed circuit", n, err)
	}
}
