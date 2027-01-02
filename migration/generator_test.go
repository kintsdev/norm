package migration

import (
	"reflect"
	"strings"
	"testing"
)

type order struct {
	TenantID int64   `db:"tenant_id" norm:"primary_key:pk,unique:number"`
	ID       int64   `db:"id" norm:"primary_key:pk"`
	Number   string  `db:"number" norm:"unique:number,varchar(20),not_null,collate:\"C\""`
	Code     string  `db:"code" norm:"unique:code,unique_name:orders_code_key"`
	UserID   int64   `db:"user_id" norm:"references:users(id),on_delete:cascade,on_update_fk:restrict,deferrable,initially_deferred"`
	ItemID   int64   `db:"item_id" norm:"fk:items(id),fk_name:order_item,index:by_item,using:hash,index_where:(item_id > 0)"`
	Total    float64 `db:"total" norm:"default:0,comment:what it's worth"`
	Secret   string  `norm:"-"`
	hidden   string
}

func TestGenerateCreateTableSQL_Parts(t *testing.T) {
	got := generateCreateTableSQL(parseModel(&order{hidden: "x"}))
	want := createTableSQL{
		Table: `CREATE TABLE IF NOT EXISTS "orders" ("tenant_id" BIGINT, "id" BIGINT, "number" varchar(20) COLLATE "C" NOT NULL, ` +
			`"code" TEXT, "user_id" BIGINT, "item_id" BIGINT, "total" DOUBLE PRECISION DEFAULT 0, PRIMARY KEY ("tenant_id", "id"))`,
		Indexes: []indexSQL{
			{"by_item", false, `CREATE INDEX IF NOT EXISTS "by_item" ON "orders" USING hash("item_id") WHERE (item_id > 0)`},
			{"idx_orders_number", true, `CREATE UNIQUE INDEX IF NOT EXISTS "idx_orders_number" ON "orders"("tenant_id", "number")`},
			{"orders_code_key", true, `CREATE UNIQUE INDEX IF NOT EXISTS "orders_code_key" ON "orders"("code")`},
		},
		Constraints: []constraintSQL{
			{"fk_orders_user_id", `ALTER TABLE "orders" ADD CONSTRAINT "fk_orders_user_id" FOREIGN KEY ("user_id") REFERENCES "users"("id") ON DELETE CASCADE ON UPDATE RESTRICT DEFERRABLE INITIALLY DEFERRED`},
			{"order_item", `ALTER TABLE "orders" ADD CONSTRAINT "order_item" FOREIGN KEY ("item_id") REFERENCES "items"("id")`},
		},
		Comments: []commentSQL{{"total", "what it's worth", `COMMENT ON COLUMN "orders"."total" IS 'what it''s worth'`}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got  %+v\nwant %+v", got, want)
	}
}

func TestIdentName(t *testing.T) {
	if got := identName("short"); got != "short" {
		t.Errorf("short: %q", got)
	}
	if got := identName(strings.Repeat("a", 70)); got != strings.Repeat("a", 63) {
		t.Errorf("long: %q", got)
	}
	// Postgres does not cut a character in half
	if got := identName(strings.Repeat("a", 62) + "ğ"); got != strings.Repeat("a", 62) {
		t.Errorf("multi-byte: %q", got)
	}
}

func TestFormatPlan_ListsEveryPart(t *testing.T) {
	got := FormatPlan(PlanResult{
		Statements: []string{`CREATE TABLE IF NOT EXISTS "a" ("id" BIGINT)`}, UnsafeStatements: []string{`ALTER TABLE "b" unsafe`},
		DestructiveStatements: []string{`ALTER TABLE "b" drop`}, Warnings: []string{"careful"}, IndexDrops: []string{"index"},
		ConstraintDrops: []string{"constraint"}, TableDrops: []string{"old table"}, TableRenames: []string{"rename"},
	})
	want := `Migration Plan
Warnings:
  - careful

["a"]
  Statements:
    - CREATE TABLE IF NOT EXISTS "a" ("id" BIGINT)

["b"]
  Unsafe:
    - ALTER TABLE "b" unsafe
  Destructive:
    - ALTER TABLE "b" drop

[tables]
  Renames:
    - rename

[tables]
  Drops:
    - old table

[indexes]
  Drops:
    - index

[constraints]
  Drops:
    - constraint

`
	if got != want {
		t.Errorf("got:\n%s", got)
	}
}
