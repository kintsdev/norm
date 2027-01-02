package e2e

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	kintsnorm "github.com/kintsdev/norm"
	"github.com/kintsdev/norm/migration"
)

type migOwner struct {
	ID    int64  `db:"id" norm:"primary_key,auto_increment"`
	Email string `db:"email" norm:"unique"`
}

type migPet struct {
	TenantID int64  `db:"tenant_id" norm:"unique:tag,index"`
	ID       int64  `db:"id" norm:"primary_key,auto_increment"`
	Tag      string `db:"tag" norm:"unique:tag,comment:it's on the collar"`
	Chip     string `db:"chip" norm:"unique:chip,unique_name:idx_chip"`
	Region   string `db:"region" norm:"unique:chip"`
	Name     string `db:"name" norm:"index:idx_by_name"`
	OwnerID  int64  `db:"owner_id" norm:"references:mig_owners(id)"`
	VetID    *int64 `db:"vet_id" norm:"references:mig_owners(id),fk_name:fk_vet"`
}

// its generated index and constraint names are longer than the 63 bytes that Postgres keeps
type migLongName struct {
	ID    int64 `db:"id" norm:"primary_key"`
	Owner int64 `db:"the_owner_who_is_responsible_for_it" norm:"index,references:mig_owners(id)"`
}

func (*migLongName) TableName() string { return "a_table_with_a_remarkably_long_name_for_this_test" }

func migModels() []any { return []any{&migOwner{}, &migPet{}, &migLongName{}} }

func names(t *testing.T, db *kintsnorm.KintsNorm, sql string) []string {
	t.Helper()
	rows, err := db.Pool().Query(testCtx(t), sql)
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(out)
	return out
}

const (
	indexNames = `SELECT indexname FROM pg_indexes WHERE schemaname = 'public' AND indexname NOT LIKE '%_pkey'`
	fkNames    = `SELECT conname FROM pg_constraint WHERE contype = 'f'`
	tableNames = `SELECT table_name::text FROM information_schema.tables WHERE table_schema = 'public'`
)

func wantNames(t *testing.T, got []string, want ...string) {
	t.Helper()
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("got  %q\nwant %q", got, want)
	}
}

func TestAutoMigrate_InstancesStartingTogether(t *testing.T) {
	const instances = 4
	for range 3 {
		cfg := freshDatabase(t)
		start, done := make(chan struct{}), make(chan error, instances)
		for range instances {
			db := connect(t, cfg)
			go func() {
				<-start
				done <- db.AutoMigrate(migModels()...)
			}()
		}
		close(start)
		for range instances {
			if err := <-done; err != nil {
				t.Errorf("migrate: %v", err)
			}
		}
	}
}

func TestAutoMigrate_RepeatedRunsChangeNothing(t *testing.T) {
	db := connect(t, freshDatabase(t))
	for range 12 {
		if err := db.AutoMigrate(migModels()...); err != nil {
			t.Fatalf("migrate: %v", err)
		}
	}
	if n := queryOne[int](t, db, `SELECT COUNT(*) FROM schema_migrations`); n != 1 {
		t.Errorf("schema_migrations has %d rows, want 1", n)
	}
	plan, err := migration.NewMigrator(db.Pool()).Plan(testCtx(t), migModels()...)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Statements) != 1 || len(plan.Warnings)+len(plan.UnsafeStatements)+len(plan.DestructiveStatements)+len(plan.IndexDrops)+len(plan.ConstraintDrops)+len(plan.TableDrops) != 0 {
		t.Errorf("plan for an up-to-date schema:\n%s", migration.FormatPlan(plan))
	}
	comment := queryOne[string](t, db, `SELECT col_description('mig_pets'::regclass, attnum) FROM pg_attribute WHERE attrelid = 'mig_pets'::regclass AND attname = 'tag'`)
	if comment != "it's on the collar" {
		t.Errorf("comment: %q", comment)
	}
}

func TestAutoMigrate_DropOptionsKeepWhatModelsDeclare(t *testing.T) {
	db := connect(t, freshDatabase(t))
	mustExec(t, db, `CREATE TABLE elsewhere (id BIGINT PRIMARY KEY, x INT, CONSTRAINT fk_elsewhere_self FOREIGN KEY (id) REFERENCES elsewhere (id))`,
		`CREATE INDEX idx_elsewhere_x ON elsewhere (x)`)
	if err := db.AutoMigrate(migModels()...); err != nil {
		t.Fatal(err)
	}
	indexes, constraints := names(t, db, indexNames), names(t, db, fkNames)
	if !slices.Contains(indexes, "idx_mig_pets_tag") || !slices.Contains(indexes, "idx_chip") || !slices.Contains(constraints, "fk_vet") {
		t.Fatalf("setup: %q %q", indexes, constraints)
	}
	mustExec(t, db,
		`CREATE INDEX idx_stale ON mig_pets (region)`, `CREATE INDEX added_by_hand ON mig_pets (region)`,
		`ALTER TABLE mig_pets ADD CONSTRAINT fk_stale FOREIGN KEY (tenant_id) REFERENCES mig_owners (id)`,
		`ALTER TABLE mig_pets ADD CONSTRAINT by_hand FOREIGN KEY (tenant_id) REFERENCES mig_owners (id)`,
		`ALTER TABLE mig_pets ADD CONSTRAINT fk_is_a_check CHECK (id > 0)`)

	if err := db.AutoMigrateWithOptions(testCtx(t), migration.ApplyOptions{AllowDropIndexes: true, AllowDropConstraints: true}, migModels()...); err != nil {
		t.Fatal(err)
	}
	wantNames(t, names(t, db, indexNames), append(indexes, "added_by_hand")...)
	wantNames(t, names(t, db, fkNames), append(constraints, "by_hand")...)
	if n := queryOne[int](t, db, `SELECT COUNT(*) FROM pg_constraint WHERE conname = 'fk_is_a_check'`); n != 1 {
		t.Errorf("a check constraint was dropped")
	}
}

func TestAutoMigrate_DropColumnsAndTables(t *testing.T) {
	db := connect(t, freshDatabase(t))
	mustExec(t, db, `CREATE TABLE mig_owners (id BIGINT PRIMARY KEY, email TEXT, old INT, CONSTRAINT fk_mig_owners_old FOREIGN KEY (id) REFERENCES mig_owners (id))`,
		`CREATE INDEX idx_mig_owners_old ON mig_owners (old)`, `CREATE TABLE leftover (id INT)`, `CREATE VIEW report AS SELECT id FROM mig_owners`)
	all := migration.ApplyOptions{AllowDropColumns: true, AllowDropIndexes: true, AllowDropConstraints: true, AllowDropTables: true}
	if err := db.AutoMigrateWithOptions(testCtx(t), all, &migOwner{}); err != nil {
		t.Fatal(err)
	}
	wantNames(t, names(t, db, tableNames), "mig_owners", "report", "schema_migrations")
	wantNames(t, names(t, db, `SELECT column_name::text FROM information_schema.columns WHERE table_name = 'mig_owners'`), "email", "id")
	wantNames(t, names(t, db, indexNames), "idx_mig_owners_email")
	wantNames(t, names(t, db, fkNames))
}

func TestAutoMigrate_IndexThatBecomesUnique(t *testing.T) {
	db := connect(t, freshDatabase(t))
	mustExec(t, db, `CREATE TABLE mig_owners (id BIGINT PRIMARY KEY, email TEXT)`, `CREATE INDEX idx_mig_owners_email ON mig_owners (email)`)
	plan, err := migration.NewMigrator(db.Pool()).Plan(testCtx(t), &migOwner{})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(plan.Warnings, "\n"), "idx_mig_owners_email exists with a different uniqueness") {
		t.Errorf("warnings: %q", plan.Warnings)
	}
	isUnique := func() bool {
		return queryOne[bool](t, db, `SELECT indisunique FROM pg_index WHERE indexrelid = 'idx_mig_owners_email'::regclass`)
	}
	if err := db.AutoMigrate(&migOwner{}); err != nil || isUnique() {
		t.Errorf("without the opt-in: err=%v unique=%v", err, isUnique())
	}
	if err := db.AutoMigrateWithOptions(testCtx(t), migration.ApplyOptions{AllowDropIndexes: true}, &migOwner{}); err != nil || !isUnique() {
		t.Errorf("with the opt-in: err=%v unique=%v", err, isUnique())
	}
}

type migClient struct {
	ID       int64  `db:"id" norm:"primary_key"`
	FullName string `db:"full_name" norm:"rename:name"`
	Level    int64  `db:"level" norm:"default:3"`
}

func (migClient) RenameTableFrom() string { return "mig_customers" }

func TestAutoMigrate_RenamesTableAndColumn(t *testing.T) {
	db := connect(t, freshDatabase(t))
	mustExec(t, db, `CREATE TABLE mig_customers (id BIGINT PRIMARY KEY, name TEXT)`, `INSERT INTO mig_customers VALUES (1, 'Ada')`)
	for range 2 {
		if err := db.AutoMigrate(&migClient{}); err != nil {
			t.Fatal(err)
		}
	}
	if row := queryOne[string](t, db, `SELECT full_name || level FROM mig_clients WHERE id = 1`); row != "Ada3" {
		t.Errorf("full_name and level = %q", row)
	}
	mustExec(t, db, `CREATE TABLE mig_customers (id BIGINT)`, `ALTER TABLE mig_clients ADD COLUMN name TEXT`)
	plan, err := migration.NewMigrator(db.Pool()).Plan(testCtx(t), &migClient{})
	if err != nil || len(plan.Statements) != 1 || len(plan.TableRenames) != 0 {
		t.Errorf("both names exist: plan=%+v err=%v", plan, err)
	}
	for _, want := range []string{"both tables mig_customers and mig_clients exist", "both name and full_name exist on mig_clients"} {
		if !strings.Contains(strings.Join(plan.Warnings, "\n"), want) {
			t.Errorf("no warning %q in %q", want, plan.Warnings)
		}
	}
}

func TestPlan_ReportsQueryErrors(t *testing.T) {
	cfg := freshDatabase(t)
	poolCfg, err := pgxpool.ParseConfig(cfg.ConnString())
	if err != nil {
		t.Fatal(err)
	}
	for _, source := range []string{"information_schema.tables", "pg_attribute", "pg_index", "pg_constraint", "pg_description"} {
		poolCfg.ConnConfig.Tracer = failQueries{containing: "FROM " + source}
		pool, err := pgxpool.NewWithConfig(testCtx(t), poolCfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := migration.NewMigrator(pool).Plan(testCtx(t), &migOwner{}); !errors.Is(err, context.Canceled) {
			t.Errorf("%s: got %v, want the query error", source, err)
		}
		pool.Close()
	}
}

// failQueries cancels the context of the queries that contain a text
type failQueries struct{ containing string }

func (f failQueries) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, f.containing) {
		ctx, cancel := context.WithCancel(ctx)
		cancel()
		return ctx
	}
	return ctx
}

func (failQueries) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func migrationDir(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, sql := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(sql), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestMigrateDir_FunctionBodies(t *testing.T) {
	db := connect(t, freshDatabase(t))
	dir := migrationDir(t, map[string]string{
		"1_answer.up.sql": `
			-- a comment; with a semicolon
			CREATE FUNCTION answer() RETURNS int LANGUAGE plpgsql AS $$
			DECLARE n int;
			BEGIN
				n := 42; -- another; one
				RETURN n;
			END;
			$$;
			CREATE TABLE notes (body TEXT DEFAULT 'a;b');
			INSERT INTO notes DEFAULT VALUES;`,
		"1_answer.down.sql": `DROP FUNCTION answer(); ALTER TABLE notes RENAME TO old_notes;`,
	})
	for range 2 {
		if err := db.MigrateUpDir(testCtx(t), dir); err != nil {
			t.Fatal(err)
		}
	}
	if n := queryOne[int](t, db, `SELECT answer()`); n != 42 {
		t.Errorf("answer() = %d", n)
	}
	if body := queryOne[string](t, db, `SELECT string_agg(body, '|') FROM notes`); body != "a;b" {
		t.Errorf("notes: %q", body)
	}
	if err := db.MigrateDownDir(testCtx(t), dir, 1); err != nil {
		t.Fatal(err)
	}
	wantNames(t, names(t, db, tableNames), "old_notes", "schema_migrations")
	if n := queryOne[int](t, db, `SELECT COUNT(*) FROM schema_migrations`); n != 0 {
		t.Errorf("%d versions are left", n)
	}
}

func TestMigrateDir_FailureRollsBackEverything(t *testing.T) {
	db := connect(t, freshDatabase(t))
	dir := migrationDir(t, map[string]string{
		"1_ok.up.sql": `CREATE TABLE one (id INT)`, "2_bad.up.sql": `CREATE TABLE two (id INT); SELECT * FROM missing_table;`,
	})
	err := db.MigrateUpDir(testCtx(t), dir)
	wantCode(t, err, kintsnorm.ErrCodeMigration)
	wantErrorContaining(t, err, "apply up 2 failed in "+filepath.Join(dir, "2_bad.up.sql"))
	wantNames(t, names(t, db, tableNames))

	wantErrorContaining(t, db.MigrateUpDir(testCtx(t), migrationDir(t, map[string]string{"1_a.up.sql": "SELECT 1", "01_b.up.sql": "SELECT 2"})), "two up migrations have version 1")
	wantErrorContaining(t, db.MigrateUpDir(testCtx(t), migrationDir(t, map[string]string{"1_a.up.sql": "\n"})), "missing up sql for version 1")
}

func TestMigrateDir_DownGateAndErrors(t *testing.T) {
	db := connect(t, freshDatabase(t))
	dir := migrationDir(t, map[string]string{
		"1_t.up.sql": `CREATE TABLE t (id INT, c INT)`, "1_t.down.sql": "-- undo\nDROP TABLE t;",
		"2_c.up.sql": `SELECT 1`, "2_c.down.sql": `ALTER TABLE t DROP c`,
		"3_x.up.sql": `SELECT 1`, "3_x.down.sql": `SELECT * FROM missing_table`,
		"4_y.up.sql": `SELECT 1`,
	})
	if err := db.MigrateUpDir(testCtx(t), dir); err != nil {
		t.Fatal(err)
	}
	wantErrorContaining(t, db.MigrateDownDir(testCtx(t), dir, 1), "missing down sql for version 4")
	mustExec(t, db, `DELETE FROM schema_migrations WHERE version = 4`)
	wantErrorContaining(t, db.MigrateDownDir(testCtx(t), dir, 1), "apply down 3 failed in "+filepath.Join(dir, "3_x.down.sql"))
	mustExec(t, db, `DELETE FROM schema_migrations WHERE version = 3`)
	wantErrorContaining(t, db.MigrateDownDir(testCtx(t), dir, 1), "DROP COLUMN blocked by safety gate")
	db.SetManualMigrationOptions(migration.ManualOptions{AllowColumnDrop: true})
	wantErrorContaining(t, db.MigrateDownDir(testCtx(t), dir, 2), "DROP TABLE blocked by safety gate")
	if n := queryOne[int](t, db, `SELECT COUNT(*) FROM information_schema.columns WHERE table_name = 't'`); n != 2 {
		t.Errorf("t has %d columns after a blocked rollback, want 2", n)
	}
	db.SetManualMigrationOptions(migration.ManualOptions{AllowColumnDrop: true, AllowTableDrop: true})
	if err := db.MigrateDownDir(testCtx(t), dir, 5); err != nil {
		t.Fatal(err)
	}
	wantNames(t, names(t, db, tableNames), "schema_migrations")
}

func TestGoMigrations_UpAndDown(t *testing.T) {
	db := connect(t, freshDatabase(t))
	ctx := testCtx(t)
	run := func(sql string) func(context.Context, pgx.Tx) error {
		return func(ctx context.Context, tx pgx.Tx) error { _, err := tx.Exec(ctx, sql); return err }
	}
	registry := migration.NewGoMigrationRegistry()
	registry.MustRegister(migration.GoMigration{Version: 20, Description: "fill", Up: run(`INSERT INTO t VALUES (1)`), Down: run(`DELETE FROM t`)})
	registry.MustRegister(migration.GoMigration{Version: 10, Description: "create", Up: run(`CREATE TABLE t (id INT)`), Down: run(`DROP TABLE t`)})

	for _, r := range []*migration.GoMigrationRegistry{nil, migration.NewGoMigrationRegistry()} {
		if err := errors.Join(db.MigrateUpGo(ctx, r), db.MigrateDownGo(ctx, r, 1)); err != nil {
			t.Errorf("nothing registered: %v", err)
		}
	}
	for range 2 {
		if err := db.MigrateUpGo(ctx, registry); err != nil {
			t.Fatal(err)
		}
	}
	if n := queryOne[int](t, db, `SELECT COUNT(*) FROM t`); n != 1 {
		t.Errorf("t has %d rows, want 1", n)
	}

	// a version that is not in the registry is neither counted nor removed
	mustExec(t, db, `INSERT INTO schema_migrations (version) VALUES (15)`)
	if err := db.MigrateDownGo(ctx, registry, 0); err != nil { // at least one step
		t.Fatal(err)
	}
	if n := queryOne[int](t, db, `SELECT COUNT(*) FROM t`); n != 0 {
		t.Errorf("t has %d rows after one step down, want 0", n)
	}
	if err := db.MigrateDownGo(ctx, registry, 5); err != nil {
		t.Fatal(err)
	}
	wantNames(t, names(t, db, tableNames), "schema_migrations")
	wantNames(t, names(t, db, `SELECT version::text FROM schema_migrations`), "15")
}

func TestGoMigrations_Errors(t *testing.T) {
	db := connect(t, freshDatabase(t))
	ctx := testCtx(t)
	boom := errors.New("boom")
	registry := migration.NewGoMigrationRegistry()
	registry.MustRegister(migration.GoMigration{Version: 1, Up: func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `CREATE TABLE t (id INT)`); err != nil {
			return err
		}
		return boom
	}})
	err := db.MigrateUpGo(ctx, registry)
	wantCode(t, err, kintsnorm.ErrCodeMigration)
	wantErrorContaining(t, err, "go migration 1 (unnamed) up failed: boom")
	if !errors.Is(err, boom) {
		t.Errorf("the cause is lost: %v", err)
	}
	wantNames(t, names(t, db, tableNames))

	ok := func(context.Context, pgx.Tx) error { return nil }
	registry = migration.NewGoMigrationRegistry()
	registry.MustRegister(migration.GoMigration{Version: 1, Up: ok})
	registry.MustRegister(migration.GoMigration{Version: 2, Description: "two", Up: ok, Down: func(context.Context, pgx.Tx) error { return boom }})
	if err := db.MigrateUpGo(ctx, registry); err != nil {
		t.Fatal(err)
	}
	wantErrorContaining(t, db.MigrateDownGo(ctx, registry, 1), "go migration 2 (two) down failed: boom")
	mustExec(t, db, `DELETE FROM schema_migrations WHERE version = 2`)
	wantErrorContaining(t, db.MigrateDownGo(ctx, registry, 1), "go migration 1: Down function not provided")
}

type migSample struct {
	ID      int64     `db:"id" norm:"primary_key,auto_increment"`
	Price   float64   `db:"price" norm:"type:decimal(10,2)"`
	Whole   float64   `db:"whole" norm:"type:numeric(8)"`
	Free    float64   `db:"free" norm:"type:numeric"`
	Small   int16     `db:"small" norm:"type:smallint"`
	Short   int32     `db:"short" norm:"type:int4"`
	Local   time.Time `db:"local" norm:"type:timestamp"`
	Exact   time.Time `db:"exact" norm:"type:timestamptz(3)"`
	Day     time.Time `db:"day" norm:"type:date"`
	Code    string    `db:"code" norm:"type:char(3)"`
	Name    string    `db:"name" norm:"varchar(40)"`
	Tags    []string  `db:"tags" norm:"type:text[]"`
	Payload []byte    `db:"payload" norm:"type:jsonb"`
}

// A table that AutoMigrate has just created from a model has the types of the model.
func TestPlan_TypesOfAnUpToDateTable(t *testing.T) {
	db := connect(t, freshDatabase(t))
	if err := db.AutoMigrate(&migSample{}); err != nil {
		t.Fatal(err)
	}
	planned := func() []string {
		plan, err := migration.NewMigrator(db.Pool()).Plan(testCtx(t), &migSample{})
		if err != nil {
			t.Fatal(err)
		}
		return slices.Sorted(slices.Values(slices.Concat(plan.Warnings, plan.UnsafeStatements)))
	}
	wantNames(t, planned())
	mustExec(t, db, `ALTER TABLE mig_samples ALTER price TYPE numeric(12,2), ALTER tags TYPE int[] USING NULL`)
	wantNames(t, planned(),
		"type change for mig_samples.price: numeric(12,2) -> decimal(10,2)",
		`ALTER TABLE "mig_samples" ALTER COLUMN "price" TYPE decimal(10,2) USING "price"::decimal(10,2)`,
		"type change for mig_samples.tags: integer[] -> text[]",
		`ALTER TABLE "mig_samples" ALTER COLUMN "tags" TYPE text[] USING "tags"::text[]`)
}

// AutoMigrate must not take the version numbers of the files, nor stand in the way of a rollback.
func TestAutoMigrateAndFilesShareTheTable(t *testing.T) {
	db := connect(t, freshDatabase(t))
	ctx := testCtx(t)
	versions := func(want ...string) {
		t.Helper()
		wantNames(t, names(t, db, `SELECT version::text FROM schema_migrations`), want...)
	}
	if err := db.AutoMigrate(&migOwner{}); err != nil {
		t.Fatal(err)
	}
	versions("-1")
	dir := migrationDir(t, map[string]string{"0001_t.up.sql": `CREATE TABLE t (id INT)`, "0001_t.down.sql": `DROP TABLE t`})
	if err := db.MigrateUpDir(ctx, dir); err != nil {
		t.Fatal(err)
	}
	wantNames(t, names(t, db, tableNames), "mig_owners", "schema_migrations", "t")
	for range 2 {
		if err := db.AutoMigrate(&migOwner{}, &migPet{}); err != nil {
			t.Fatal(err)
		}
	}
	versions("-2", "-1", "1")

	db.SetManualMigrationOptions(migration.ManualOptions{AllowTableDrop: true})
	if err := db.MigrateDownDir(ctx, dir, 5); err != nil {
		t.Fatal(err)
	}
	versions("-2", "-1")
	wantNames(t, names(t, db, tableNames), "mig_owners", "mig_pets", "schema_migrations")
}

func TestMigrateUpDir_ChangedFile(t *testing.T) {
	db := connect(t, freshDatabase(t))
	up := func(sql string) error {
		return db.MigrateUpDir(testCtx(t), migrationDir(t, map[string]string{"1_t.up.sql": sql, "2_u.up.sql": "CREATE TABLE IF NOT EXISTS u (id INT)"}))
	}
	for _, sql := range []string{"CREATE TABLE t (\n\tid INT)", "CREATE TABLE t (\r\n\tid INT)"} { // git may change line endings
		if err := up(sql); err != nil {
			t.Fatal(err)
		}
	}
	mustExec(t, db, `DROP TABLE u`, `DELETE FROM schema_migrations WHERE version = 2`)
	err := up("CREATE TABLE t (id BIGINT)")
	wantCode(t, err, kintsnorm.ErrCodeMigration)
	wantErrorContaining(t, err, "version 1 is applied, but not with the content of")
	wantNames(t, names(t, db, tableNames), "schema_migrations", "t") // nothing else was applied

	mustExec(t, db, `UPDATE schema_migrations SET checksum = NULL`) // nothing to compare with
	if err := up("CREATE TABLE t (id BIGINT)"); err != nil {
		t.Error(err)
	}
}
