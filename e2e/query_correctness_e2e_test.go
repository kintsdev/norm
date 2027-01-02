package e2e

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	kintsnorm "github.com/kintsdev/norm"
)

// TenantDoc -> tenant_docs
type TenantDoc struct {
	ID        int64      `db:"id" norm:"primary_key,auto_increment"`
	TenantID  int64      `db:"tenant_id" norm:"not_null"`
	Status    string     `db:"status" norm:"not_null"`
	DeletedAt *time.Time `db:"deleted_at"`
}

func seedTenantDocs(t *testing.T) {
	t.Helper()
	if err := kn.AutoMigrate(&TenantDoc{}); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	mustExec(t, kn, "TRUNCATE tenant_docs RESTART IDENTITY",
		"INSERT INTO tenant_docs(tenant_id, status) VALUES (1,'new'), (1,'done'), (2,'new'), (2,'done')")
}

// An OR inside one condition must not reach across the conditions it is combined with.
func TestConditionsDoNotLeakAcrossOr(t *testing.T) {
	ctx := testCtx(t)
	either := kintsnorm.Or(kintsnorm.Eq("status", "new"), kintsnorm.Eq("status", "done"))
	tenant := kintsnorm.Eq("tenant_id", 1)
	repo := kintsnorm.NewRepository[TenantDoc](kn)
	active := "SELECT count(*) FROM tenant_docs WHERE tenant_id = $1 AND deleted_at IS NULL"

	t.Run("repository reads", func(t *testing.T) {
		seedTenantDocs(t)
		docs, err := repo.Find(ctx, tenant, either)
		if err != nil || len(docs) != 2 {
			t.Errorf("Find: got %d rows, err %v, want the 2 of tenant 1", len(docs), err)
		}
		if n, err := repo.Count(ctx, tenant, either); err != nil || n != 2 {
			t.Errorf("Count: got %d, err %v, want 2", n, err)
		}
	})
	t.Run("default soft-delete scope", func(t *testing.T) {
		seedTenantDocs(t)
		mustExec(t, kn, "UPDATE tenant_docs SET deleted_at = now() WHERE id = 1")
		if docs, err := repo.Find(ctx, either); err != nil || len(docs) != 3 {
			t.Errorf("got %d rows, err %v, want the 3 not deleted", len(docs), err)
		}
	})
	t.Run("keyset", func(t *testing.T) {
		seedTenantDocs(t)
		var docs []TenantDoc
		err := kn.Query().Table("tenant_docs").WhereCond(either).OrderBy("id").After("id", 3).Find(ctx, &docs)
		if err != nil || len(docs) != 1 {
			t.Errorf("got %d rows, err %v, want 1", len(docs), err)
		}
	})
	t.Run("writes", func(t *testing.T) {
		seedTenantDocs(t)
		scoped := func() *kintsnorm.QueryBuilder {
			return kn.Query().Table("tenant_docs").WhereCond(tenant).WhereCond(either)
		}
		if n, err := scoped().Set("status = ?", "done").ExecUpdate(ctx, nil); err != nil || n != 2 {
			t.Errorf("update: affected %d, err %v, want 2", n, err)
		}
		if n, err := scoped().Delete(ctx); err != nil || n != 2 {
			t.Errorf("soft delete: affected %d, err %v, want 2", n, err)
		}
		if n, err := scoped().HardDelete().Delete(ctx); err != nil || n != 2 {
			t.Errorf("hard delete: affected %d, err %v, want 2", n, err)
		}
		if n := queryOne[int64](t, kn, active, 2); n != 2 {
			t.Errorf("tenant 2 has %d rows left, want 2", n)
		}
	})
}

func TestScanConvertsOrFails(t *testing.T) {
	ctx := testCtx(t)
	type row struct {
		Ptr    *int            `db:"ptr"`
		Num    float64         `db:"num"`
		NumPtr *float64        `db:"num_ptr"`
		Tags   []string        `db:"tags"`
		IDs    []int64         `db:"ids"`
		Big    string          `db:"big"`
		UUID   string          `db:"uuid"`
		Addr   string          `db:"addr"`
		Bytes  string          `db:"bytes"`
		Stamp  string          `db:"stamp"`
		Meta   map[string]any  `db:"meta"`
		Doc    struct{ A int } `db:"doc"`
		Null   int64           `db:"nul"`
		NulPtr *string         `db:"nul_ptr"`
	}
	const query = `SELECT 7::bigint AS ptr, 12.5::numeric AS num, 1.25::numeric AS num_ptr, '{a,b}'::text[] AS tags, '{1,2}'::bigint[] AS ids,
		300::bigint AS big, '0b0f7f5e-9c41-4b60-8d8a-111111111111'::uuid AS uuid, '10.0.0.0/8'::cidr AS addr, '\x4142'::bytea AS bytes,
		'2024-01-02'::date AS stamp, '{"k":"v"}'::jsonb AS meta, '{"A":3}'::jsonb AS doc, NULL::bigint AS nul, NULL::text AS nul_ptr, 1 AS extra
		FROM generate_series(1, 2)`
	seven, numPtr := 7, 1.25
	want := row{Ptr: &seven, Num: 12.5, NumPtr: &numPtr, Tags: []string{"a", "b"}, IDs: []int64{1, 2}, Big: "300",
		UUID: "0b0f7f5e-9c41-4b60-8d8a-111111111111", Addr: "10.0.0.0/8", Bytes: "AB", Stamp: "2024-01-02 00:00:00 +0000 UTC",
		Meta: map[string]any{"k": "v"}, Doc: struct{ A int }{3}}

	var got []row
	if err := kn.Query().Raw(query).Find(ctx, &got); err != nil {
		t.Fatalf("find: %v", err)
	}
	if len(got) != 2 || !reflect.DeepEqual(got[0], want) || !reflect.DeepEqual(got[1], want) {
		t.Errorf("got  %+v\nwant %+v twice", got, want)
	}
	if got[0].Ptr == got[1].Ptr {
		t.Error("rows share one pointer")
	}
	var ptrs []*row
	if err := kn.Query().Raw(query).Find(ctx, &ptrs); err != nil || len(ptrs) != 2 || !reflect.DeepEqual(*ptrs[1], want) {
		t.Errorf("slice of pointers: got %d rows, err %v", len(ptrs), err)
	}

	// A value that does not fit must be an error that names the column, not a zero.
	for name, query := range map[string]string{
		"text into int":  "SELECT 'x'::text AS nul",
		"overflow":       "SELECT 1.5::float8 AS nul",
		"jsonb into int": `SELECT '{}'::jsonb AS nul`,
	} {
		var rows []row
		err := kn.Query().Raw(query).Find(ctx, &rows)
		if wantErrorContaining(t, err, "nul"); err == nil {
			t.Errorf("%s: got %+v", name, rows)
		}
	}
}

func TestFindRejectsBadDestinationBeforeRunning(t *testing.T) {
	ctx := testCtx(t)
	seedTenantDocs(t)
	insert := func() *kintsnorm.QueryBuilder {
		return kn.Query().Table("tenant_docs").Insert("tenant_id", "status").Values(9, "x").Returning("id")
	}
	var ints []int64
	var docs []TenantDoc
	calls := map[string]func() error{
		"ExecInsert nil":     func() error { _, err := insert().ExecInsert(ctx, nil); return err },
		"ExecInsert structs": func() error { _, err := insert().ExecInsert(ctx, &docs); return err },
		"ExecUpdate nil": func() error {
			_, err := kn.Query().Table("tenant_docs").Set("tenant_id = 9").Where("id = ?", 1).Returning("id").ExecUpdate(ctx, nil)
			return err
		},
		"Raw into []int64": func() error {
			return kn.Query().Raw("INSERT INTO tenant_docs(tenant_id, status) VALUES (9,'x') RETURNING id").Find(ctx, &ints)
		},
		"Raw into nil": func() error {
			return kn.Query().Raw("INSERT INTO tenant_docs(tenant_id, status) VALUES (9,'x') RETURNING id").Find(ctx, nil)
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) { wantCode(t, call(), kintsnorm.ErrCodeValidation) })
	}
	if n := queryOne[int64](t, kn, "SELECT count(*) FROM tenant_docs WHERE tenant_id = 9"); n != 0 {
		t.Errorf("%d rows were written by calls that returned an error", n)
	}
}

func TestRawPlaceholders(t *testing.T) {
	ctx := testCtx(t)
	seedTenantDocs(t)
	count := func(t *testing.T, qb *kintsnorm.QueryBuilder, want int) {
		t.Helper()
		var rows []map[string]any
		if err := qb.Find(ctx, &rows); err != nil || len(rows) != want {
			t.Errorf("got %d rows, err %v, want %d", len(rows), err, want)
		}
	}
	docs := func() *kintsnorm.QueryBuilder { return kn.Query().Table("tenant_docs") }

	t.Run("slice argument", func(t *testing.T) {
		count(t, kn.Query().Raw("SELECT * FROM tenant_docs WHERE id = any(?)", []int64{1, 2}), 2)
		count(t, kn.Query().Raw("SELECT * FROM tenant_docs WHERE status = any(?)", []string{"new"}), 2)
	})
	t.Run("nil argument", func(t *testing.T) {
		count(t, kn.Query().Raw("SELECT * FROM tenant_docs WHERE id IS DISTINCT FROM ?", nil), 4)
	})
	t.Run("question mark in quotes and comments", func(t *testing.T) {
		count(t, kn.Query().Raw("SELECT '?' AS \"a?\", $$?$$, E'\\'?' /* ? */ FROM tenant_docs WHERE id = ? -- ?", 1), 1)
		count(t, docs().Where("status <> '?' AND id = ?", 1).Where("tenant_id = ?", 1), 1)
		if n, err := docs().Set("status = '?' || ?", "x").Where("id = ?", 1).ExecUpdate(ctx, nil); err != nil || n != 1 {
			t.Errorf("update: affected %d, err %v", n, err)
		}
	})
	t.Run("dollar sign in quotes", func(t *testing.T) {
		if n, err := docs().Set("status = ?", "y").Where("status <> '$1' AND id = ?", 2).ExecUpdate(ctx, nil); err != nil || n != 1 {
			t.Errorf("update: affected %d, err %v", n, err)
		}
		count(t, kn.Query().Raw("SELECT 1 WHERE '$1' <> ?", "$1"), 0)
	})
	t.Run("jsonb operators", func(t *testing.T) {
		count(t, kn.Query().Raw(`SELECT 1 WHERE '{"a":1}'::jsonb ?? ?`, "a"), 1)
		count(t, kn.Query().Raw(`SELECT 1 WHERE '{"a":1}'::jsonb ??| ?`, []string{"a", "b"}), 1)
		count(t, docs().Where(`'{"a":1}'::jsonb ?? 'a'`).Where("id = ?", 1), 1)
		// without arguments there is nothing to bind, so '?' can only be the operator
		count(t, kn.Query().Raw(`SELECT 1 WHERE '{"a":1}'::jsonb ? 'a'`), 1)
	})
	t.Run("named parameters skip quotes and comments", func(t *testing.T) {
		count(t, kn.Query().RawNamed(`SELECT ':x' AS ":y" /* :z */ WHERE :a::int = 1`, map[string]any{"a": 1}), 1)
	})
	t.Run("a forgotten argument is an error", func(t *testing.T) {
		var rows []map[string]any
		if err := docs().Where("tenant_id = ?").Where("id = ?", 2).Find(ctx, &rows); err == nil {
			t.Errorf("the argument of the second condition was bound to the first: %d rows", len(rows))
		}
	})
}

func TestLastReversesEveryColumn(t *testing.T) {
	ctx := testCtx(t)
	seedTenantDocs(t)
	for order, want := range map[string]int64{
		"tenant_id ASC, id ASC":                 4,
		"tenant_id DESC, id ASC":                2,
		"tenant_id, id DESC":                    3,
		"coalesce(tenant_id, 0) desc, id":       2,
		"nullif(id, 4) ASC NULLS LAST, id":      4,
		"nullif(id, 4) DESC NULLS LAST, id ASC": 4,
		"nullif(id, 4) ASC NULLS FIRST, id":     3,
	} {
		var doc TenantDoc
		if err := kn.Query().Table("tenant_docs").OrderBy(order).Last(ctx, &doc); err != nil || doc.ID != want {
			t.Errorf("OrderBy(%q).Last: got id %d, err %v, want %d", order, doc.ID, err, want)
		}
	}
}

func TestKeysetUsesDirectionOfItsColumn(t *testing.T) {
	ctx := testCtx(t)
	seedTenantDocs(t)
	for order, want := range map[string][]int64{
		"id DESC NULLS LAST":                      {2, 1},
		"id DESC, tenant_id ASC":                  {2, 1},
		"tenant_id ASC, id DESC":                  {2, 1},
		`"id" desc, status`:                       {2, 1},
		"tenant_docs.id DESC":                     {2, 1},
		"id ASC, tenant_id DESC":                  {4},
		"id NULLS FIRST":                          {4},
		"tenant_docs.id NULLS FIRST, status desc": {4},
	} {
		var docs []TenantDoc
		if err := kn.Query().Table("tenant_docs").OrderBy(order).After("id", 3).Find(ctx, &docs); err != nil {
			t.Errorf("%q: %v", order, err)
		}
		var ids []int64
		for _, d := range docs {
			ids = append(ids, d.ID)
		}
		if !slices.Equal(ids, want) {
			t.Errorf("OrderBy(%q).After(id, 3): got %v, want %v", order, ids, want)
		}
	}
}

func TestReadPoolNeverReceivesWrites(t *testing.T) {
	ctx := testCtx(t)
	seedTenantDocs(t)
	cfg := baseConfig(t)
	cfg.ReadOnlyConnString = readOnlyReplica(cfg)
	db := connect(t, cfg)
	var rows []map[string]any

	if _, err := db.Query().Table("tenant_docs").Insert("tenant_id", "status").Values(3, "x").Returning("id").ExecInsert(ctx, &rows); err != nil {
		t.Errorf("insert returning: %v", err)
	}
	if _, err := db.Query().Table("tenant_docs").Set("status = ?", "y").Where("tenant_id = ?", 3).Returning("id").ExecUpdate(ctx, &rows); err != nil {
		t.Errorf("update returning: %v", err)
	}
	for _, sql := range []string{
		"INSERT INTO tenant_docs(tenant_id, status) VALUES (3,'z') RETURNING id",
		"-- note\nWITH gone AS (DELETE FROM tenant_docs WHERE tenant_id = 3 RETURNING id) SELECT * FROM gone",
		"SELECT id FROM tenant_docs WHERE id = 1 FOR UPDATE",
	} {
		if err := db.Query().Raw(sql).Find(ctx, &rows); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
	repo := kintsnorm.NewRepository[TenantDoc](db)
	if err := repo.CreateBatch(ctx, []*TenantDoc{{TenantID: 4, Status: "b"}}); err != nil {
		t.Errorf("CreateBatch: %v", err)
	}
	if _, err := repo.CreateCopyFrom(ctx, []*TenantDoc{{TenantID: 4, Status: "c"}}, "tenant_id", "status"); err != nil {
		t.Errorf("CreateCopyFrom: %v", err)
	}
	// plain reads, also ones that only mention a write in a string, stay on the replica
	rows = nil
	if err := db.Query().Raw("SELECT current_setting('application_name') AS app, 'insert' AS updated_at").Find(ctx, &rows); err != nil || rows[0]["app"] != "replica" {
		t.Errorf("read went to %v, err %v", rows, err)
	}
}

// Errors of a SELECT or of INSERT ... RETURNING arrive while rows are read, not when the query starts.
func TestErrorsWhileReadingRowsAreWrappedAndLogged(t *testing.T) {
	ctx := testCtx(t)
	resetTxItems(t, ctx)
	logger := &captureLogger{}
	db := connect(t, baseConfig(t), kintsnorm.WithLogger(logger), kintsnorm.WithLogMode(kintsnorm.LogError))
	mustExec(t, db, "INSERT INTO tx_items(name) VALUES ('dup')")
	var rows []map[string]any
	repo := kintsnorm.NewRepository[TxItem](db)

	_, err := db.Query().Table("tx_items").Insert("name").Values("dup").Returning("id").ExecInsert(ctx, &rows)
	wantCode(t, err, kintsnorm.ErrCodeDuplicate)
	mustExec(t, db, "INSERT INTO tx_items(name) VALUES ('other')")
	_, err = db.Query().Table("tx_items").Set("name = 'dup'").Where("name = ?", "other").Returning("id").ExecUpdate(ctx, &rows)
	wantCode(t, err, kintsnorm.ErrCodeDuplicate)
	if len(logger.entries) != 2 || logger.entries[0].msg != "query_error" {
		t.Errorf("got log entries %+v, want one query_error per failure", logger.entries)
	}

	id := queryOne[int64](t, db, "SELECT id FROM tx_items WHERE name = 'other'")
	wantCode(t, repo.UpdatePartial(ctx, id, map[string]any{"name": "dup"}), kintsnorm.ErrCodeDuplicate)
	mustExec(t, db, "DROP TABLE IF EXISTS tx_item_refs", "CREATE TABLE tx_item_refs(item_id BIGINT REFERENCES tx_items(id) ON DELETE RESTRICT)")
	t.Cleanup(func() { mustExec(t, kn, "DROP TABLE tx_item_refs") })
	mustExec(t, db, "INSERT INTO tx_item_refs SELECT min(id) FROM tx_items")
	wantCode(t, repo.Delete(ctx, queryOne[int64](t, db, "SELECT min(id) FROM tx_items")), kintsnorm.ErrCodeConstraint)
	wantCode(t, kintsnorm.NewRepository[TenantDoc](db).SoftDelete(ctx, "not a number"), kintsnorm.ErrCodeInvalidCast)
}

func TestExclusionViolationIsAConstraintError(t *testing.T) {
	mustExec(t, kn, "DROP TABLE IF EXISTS spans", "CREATE TABLE spans (r int4range, EXCLUDE USING gist (r WITH &&))", "INSERT INTO spans VALUES ('[1,5)')")
	err := kn.Query().Raw("INSERT INTO spans VALUES ('[2,3)')").Exec(testCtx(t))
	wantCode(t, err, kintsnorm.ErrCodeConstraint)
}

func TestFirstNotFoundKeepsCode(t *testing.T) {
	seedTenantDocs(t)
	var doc TenantDoc
	err := kn.Query().Raw("SELECT * FROM tenant_docs WHERE id = ?", 999).First(testCtx(t), &doc)
	wantCode(t, err, kintsnorm.ErrCodeNotFound)
	var docs []TenantDoc
	wantCode(t, kn.Query().Table("tenant_docs").Where("id = ?", 999).First(testCtx(t), &docs), kintsnorm.ErrCodeNotFound)
}

func TestInsertStructLeavesTheKeyToTheDatabase(t *testing.T) {
	seedTenantDocs(t)
	for range 2 { // the second call used to fail, because both wrote id 0
		if _, err := kn.Query().Table("tenant_docs").InsertStruct(testCtx(t), &TenantDoc{TenantID: 7, Status: "s"}); err != nil {
			t.Error(err)
		}
	}
	if n := queryOne[int64](t, kn, "SELECT count(*) FROM tenant_docs WHERE tenant_id = 7 AND id > 0"); n != 2 {
		t.Errorf("%d rows, want 2", n)
	}
}

// shout is a text that changes when it is read
type shout string

func (s *shout) Scan(value any) error {
	*s = shout(strings.ToUpper(fmt.Sprint(value)))
	return nil
}

// whisper is the same for pgx
type whisper string

func (w *whisper) ScanText(value pgtype.Text) error {
	*w = whisper(strings.ToLower(value.String))
	return nil
}

func TestTextsOfManyRows(t *testing.T) {
	type label string
	type note struct {
		ID      int64   `db:"id"`
		Plain   string  `db:"plain"`
		Limited label   `db:"limited"`
		Padded  string  `db:"padded"`
		Missing string  `db:"missing"`
		Pointer *string `db:"pointer"`
		Shout   shout   `db:"shout"`
		Whisper whisper `db:"whisper"`
		Number  string  `db:"number"`
	}
	ctx := testCtx(t)
	// the lengths go past what shares memory, and every third row has no text in some columns
	const source = `(SELECT i AS id, repeat('ş'||i, i % 90) AS plain, left('l'||i, i % 5)::varchar(9) AS limited,
		i::text::char(6) AS padded, CASE WHEN i % 3 > 0 THEN 'm'||i END AS missing, CASE WHEN i % 3 > 0 THEN 'p'||i END AS pointer,
		'Shout'||i AS shout, 'Whisper'||i AS whisper, i AS number FROM generate_series(1, 400) i) AS notes`
	want := func(i int) note {
		n := note{
			ID: int64(i), Plain: strings.Repeat(fmt.Sprint("ş", i), i%90), Limited: label(fmt.Sprint("l", i)), Padded: fmt.Sprintf("%-6d", i),
			Shout: shout(fmt.Sprint("SHOUT", i)), Whisper: whisper(fmt.Sprint("whisper", i)), Number: fmt.Sprint(i),
		}
		n.Limited = n.Limited[:min(i%5, len(n.Limited))]
		if i%3 > 0 {
			n.Missing, n.Pointer = fmt.Sprint("m", i), new(fmt.Sprint("p", i))
		}
		return n
	}
	for name, limit := range map[string]int{"all": 0, "exact limit": 400, "high limit": 100000} {
		t.Run(name, func(t *testing.T) {
			qb := kn.Query().Table(source).OrderBy("id")
			if limit > 0 {
				qb = qb.Limit(limit)
			}
			var notes []note
			if err := qb.Find(ctx, &notes); err != nil || len(notes) != 400 {
				t.Fatalf("%d notes, err %v", len(notes), err)
			}
			for i, got := range notes {
				if want := want(i + 1); !reflect.DeepEqual(got, want) {
					t.Fatalf("row %d:\n got %+v\nwant %+v", i+1, got, want)
				}
			}
		})
	}
}
