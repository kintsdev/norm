package e2e

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	kintsnorm "github.com/kintsdev/norm"
)

type retItem struct {
	ID        int64     `db:"id" norm:"primary_key,auto_increment"`
	Code      string    `db:"code" norm:"unique,not_null"`
	Status    string    `db:"status" norm:"default:'new'"`
	Active    bool      `db:"active" norm:"default:true"`
	Note      *string   `db:"note" norm:"default:null"`
	CreatedAt time.Time `db:"created_at" norm:"not_null,default:now()"`
	seenID    int64
}

func (i *retItem) AfterCreate(context.Context) error { i.seenID = i.ID; return nil }

// every field of it is filled in by the database
type retTicket struct {
	ID        int64     `db:"id" norm:"primary_key,auto_increment"`
	CreatedAt time.Time `db:"created_at" norm:"default:now()"`
}

func retItems(t *testing.T, opts ...kintsnorm.Option) (*kintsnorm.KintsNorm, kintsnorm.Repository[retItem]) {
	t.Helper()
	db := connect(t, freshDatabase(t), opts...)
	if err := db.AutoMigrate(&retItem{}, &retTicket{}); err != nil {
		t.Fatal(err)
	}
	return db, kintsnorm.NewRepository[retItem](db)
}

// wantStored compares an entity with its row
func wantStored(t *testing.T, repo kintsnorm.Repository[retItem], got *retItem) {
	t.Helper()
	stored, err := repo.FindOne(testCtx(t), kintsnorm.Eq("code", got.Code))
	if err != nil {
		t.Fatalf("%s: %v", got.Code, err)
	}
	stored.seenID = got.seenID
	if got.ID == 0 || !reflect.DeepEqual(got, stored) {
		t.Errorf("entity %+v\nrow    %+v", got, stored)
	}
}

func TestCreateFillsInWhatTheDatabaseChose(t *testing.T) {
	var audits []kintsnorm.AuditEntry
	db, repo := retItems(t, kintsnorm.WithAuditHook(kintsnorm.AuditHookFunc(func(_ context.Context, e kintsnorm.AuditEntry) { audits = append(audits, e) })))
	ctx := testCtx(t)

	item := &retItem{Code: "a"}
	if err := repo.Create(ctx, item); err != nil {
		t.Fatal(err)
	}
	wantStored(t, repo, item)
	if item.Status != "new" || !item.Active || item.seenID != item.ID {
		t.Errorf("defaults are missing, or the hook ran too early: %+v", item)
	}
	if len(audits) != 1 || audits[0].EntityID != item.ID {
		t.Errorf("audits: %+v", audits)
	}

	// given values are kept, and the key still comes from the database
	given := &retItem{ID: 99, Code: "b", Status: "old", CreatedAt: time.Date(2020, 1, 2, 3, 4, 5, 0, time.Local)}
	if err := repo.Create(ctx, given); err != nil {
		t.Fatal(err)
	}
	wantStored(t, repo, given)
	if given.ID != 2 || given.Status != "old" || given.CreatedAt.Year() != 2020 {
		t.Errorf("got %+v", given)
	}

	// a rejected insert leaves the entity alone
	twin := &retItem{Code: "a"}
	wantCode(t, repo.Create(ctx, twin), kintsnorm.ErrCodeDuplicate)
	if *twin != (retItem{Code: "a"}) {
		t.Errorf("changed by a failed insert: %+v", twin)
	}

	ticket := &retTicket{}
	if err := kintsnorm.NewRepository[retTicket](db).Create(ctx, ticket); err != nil || ticket.ID != 1 || ticket.CreatedAt.IsZero() {
		t.Errorf("row of defaults only: %+v, err %v", ticket, err)
	}
}

func TestUpsertFillsInTheIDOfTheExistingRow(t *testing.T) {
	_, repo := retItems(t)
	ctx := testCtx(t)
	first := &retItem{Code: "a", Status: "one"}
	if err := repo.Upsert(ctx, first, []string{"code"}, []string{"status"}); err != nil {
		t.Fatal(err)
	}
	wantStored(t, repo, first)
	second := &retItem{Code: "a", Status: "two"}
	if err := repo.Upsert(ctx, second, []string{"code"}, []string{"status"}); err != nil {
		t.Fatal(err)
	}
	wantStored(t, repo, second)
	if second.ID != first.ID || !second.CreatedAt.Equal(first.CreatedAt) {
		t.Errorf("first %+v, second %+v", first, second)
	}
}

func TestUpsertByID(t *testing.T) {
	_, repo := retItems(t)
	ctx := testCtx(t)
	item := &retItem{Code: "a"}
	if err := repo.Create(ctx, item); err != nil {
		t.Fatal(err)
	}
	item.Code = "b"
	if err := repo.Upsert(ctx, item, []string{"id"}, []string{"code"}); err != nil {
		t.Fatal(err)
	}
	stored, err := repo.Find(ctx)
	if err != nil || len(stored) != 1 || stored[0].Code != "b" {
		t.Errorf("want the one row updated, got %d rows, err %v", len(stored), err)
	}
}

func TestCreateBatchFillsInEveryEntity(t *testing.T) {
	db, repo := retItems(t)
	ctx := testCtx(t)
	// the set of written columns changes along the way, so the batch needs several statements
	items := make([]*retItem, 1000)
	for i := range items {
		items[i] = &retItem{Code: fmt.Sprintf("c%04d", i)}
		if i%300 > 250 {
			items[i].Status = "given"
		}
	}
	if err := repo.CreateBatch(ctx, items); err != nil {
		t.Fatal(err)
	}
	stored, err := repo.Find(ctx)
	if err != nil || len(stored) != len(items) {
		t.Fatalf("%d rows, err %v", len(stored), err)
	}
	byCode := map[string]*retItem{}
	for _, s := range stored {
		byCode[s.Code] = s
	}
	for _, item := range items {
		want := *byCode[item.Code]
		want.seenID = want.ID
		if *item != want {
			t.Fatalf("entity %+v\nrow    %+v", item, want)
		}
	}

	tickets := []*retTicket{{}, {}, {}}
	if err := kintsnorm.NewRepository[retTicket](db).CreateBatch(ctx, tickets); err != nil || tickets[2].ID != 3 {
		t.Errorf("rows of defaults only: %+v, err %v", tickets[2], err)
	}

	err = repo.CreateBatch(ctx, []*retItem{{Code: "x"}, {Code: "y"}, {Code: "c0001"}})
	wantCode(t, err, kintsnorm.ErrCodeDuplicate)
	if n, err := repo.Count(ctx); err != nil || n != 1000 {
		t.Errorf("%d rows after a failed batch, want 1000 (%v)", n, err)
	}
}

// When a trigger skips rows, the returned ones cannot be assigned to entities.
func TestCreateBatchDoesNotGuessIDs(t *testing.T) {
	db, repo := retItems(t)
	mustExec(t, db, `CREATE FUNCTION skip_b() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.code = 'b' THEN RETURN NULL; END IF; RETURN NEW; END $$`,
		`CREATE TRIGGER skip_b BEFORE INSERT ON ret_items FOR EACH ROW EXECUTE FUNCTION skip_b()`)
	items := []*retItem{{Code: "a"}, {Code: "b"}, {Code: "c"}, {Code: "d"}}
	if err := repo.CreateBatch(testCtx(t), items); err != nil {
		t.Fatal(err)
	}
	if n, _ := repo.Count(testCtx(t)); n != 3 {
		t.Errorf("%d rows, want 3", n)
	}
	for _, item := range items {
		if item.ID != 0 || item.Status != "" {
			t.Errorf("guessed values: %+v", item)
		}
	}
}

func TestInsertStructWorksWithoutSelectPrivilege(t *testing.T) {
	db, _ := retItems(t)
	mustExec(t, db, `DROP ROLE IF EXISTS norm_e2e_writer`, `CREATE ROLE norm_e2e_writer`, `GRANT USAGE ON SCHEMA public TO norm_e2e_writer`,
		`GRANT INSERT ON ret_items TO norm_e2e_writer`)
	defer mustExec(t, db, `DROP OWNED BY norm_e2e_writer`, `DROP ROLE norm_e2e_writer`)
	err := db.WithRLS(testCtx(t), kintsnorm.RLSContext{Role: "norm_e2e_writer"}, func(tx kintsnorm.Transaction) error {
		_, err := tx.Query().Table("ret_items").InsertStruct(testCtx(t), &retItem{Code: "a"})
		return err
	})
	if err != nil {
		t.Errorf("insert-only role: %v", err)
	}
}

// queryCounter counts the round trips of statements
type queryCounter struct {
	mu               sync.Mutex
	queries, batches int
}

func (c *queryCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.queries++
	return ctx
}
func (c *queryCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
func (c *queryCounter) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.batches++
	return ctx
}
func (c *queryCounter) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (c *queryCounter) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}

func TestFindPageNeedsOneRoundTrip(t *testing.T) {
	db, repo := retItems(t)
	ctx := testCtx(t)
	for i := range 7 {
		if err := repo.Create(ctx, &retItem{Code: fmt.Sprint(i), Active: i != 3, Status: "s"}); err != nil {
			t.Fatal(err)
		}
	}
	cfg := db.Pool().Config().ConnConfig.Copy()
	counter := &queryCounter{}
	cfg.Tracer = counter
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx) //nolint:errcheck // nothing is written
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	counter.queries = 0
	page, err := kintsnorm.NewRepositoryWithExecutor[retItem](db, tx).
		FindPage(ctx, kintsnorm.PageRequest{Limit: 3, Offset: 3, OrderBy: "id"}, kintsnorm.Gt("id", 1))
	if err != nil {
		t.Fatal(err)
	}
	if page.Total != 6 || len(page.Items) != 3 || page.Items[0].Code != "4" || page.Limit != 3 || page.Offset != 3 {
		t.Errorf("page %+v", page)
	}
	if counter.queries != 0 || counter.batches != 1 {
		t.Errorf("%d queries and %d batches, want a single batch", counter.queries, counter.batches)
	}
}

func TestFindPageErrors(t *testing.T) {
	_, repo := retItems(t)
	for name, c := range map[string]struct {
		page kintsnorm.PageRequest
		cond kintsnorm.Condition
		sql  string
	}{
		"count": {kintsnorm.PageRequest{Limit: 1}, kintsnorm.Eq("missing", 1), "SELECT COUNT(*)"},
		"items": {kintsnorm.PageRequest{Limit: 1, OrderBy: "missing"}, kintsnorm.Eq("id", 1), "SELECT * FROM"},
	} {
		_, err := repo.FindPage(testCtx(t), c.page, c.cond)
		wantCode(t, err, kintsnorm.ErrCodeInvalidColumn)
		var oe *kintsnorm.ORMError
		if errors.As(err, &oe) && !strings.HasPrefix(oe.Query, c.sql) {
			t.Errorf("%s: the error belongs to %q", name, oe.Query)
		}
	}
	page, err := repo.FindPage(testCtx(t), kintsnorm.PageRequest{Limit: 5})
	if err != nil || page.Items == nil || len(page.Items) != 0 || page.Total != 0 {
		t.Errorf("empty page: %+v, err %v", page, err)
	}
}

func TestTxOptions(t *testing.T) {
	db, repo := retItems(t)
	ctx := testCtx(t)
	// one transaction at a time: each holds a connection, and the pool may have few
	in := func(opts *kintsnorm.TxOptions, fn func(tx kintsnorm.Transaction)) {
		t.Helper()
		tx, err := db.Tx().BeginTx(ctx, opts)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		fn(tx)
	}
	wantSettings := func(opts *kintsnorm.TxOptions, want string) {
		t.Helper()
		in(opts, func(tx kintsnorm.Transaction) {
			var got string
			err := tx.Exec().QueryRow(ctx, "SELECT current_setting('transaction_isolation') || ', read only ' || current_setting('transaction_read_only')").Scan(&got)
			if err != nil || got != want {
				t.Errorf("%+v: %s, err %v, want %s", opts, got, err, want)
			}
		})
	}
	wantSettings(nil, "read committed, read only off")
	wantSettings(&kintsnorm.TxOptions{}, "read committed, read only off")
	wantSettings(&kintsnorm.TxOptions{Isolation: pgx.Serializable}, "serializable, read only off")
	wantSettings(&kintsnorm.TxOptions{ReadOnly: true}, "read committed, read only on")

	in(&kintsnorm.TxOptions{ReadOnly: true}, func(tx kintsnorm.Transaction) {
		if err := kintsnorm.NewRepositoryWithExecutor[retItem](db, tx.Exec()).Create(ctx, &retItem{Code: "x"}); err == nil {
			t.Errorf("a read-only transaction accepted a write")
		}
	})
	if n, err := repo.Count(ctx); err != nil || n != 0 {
		t.Errorf("%d rows, err %v", n, err)
	}
}
