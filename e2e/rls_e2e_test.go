//lint:file-ignore SA1019 the deprecated session functions must keep working

//nolint:staticcheck // the same for golangci-lint
package e2e

import (
	"errors"
	"testing"

	kintsnorm "github.com/kintsdev/norm"
)

// Session settings live on a connection, so these tests use a pool with a single one.
func TestSessionVarAndRole(t *testing.T) {
	ctx := testCtx(t)
	cfg := baseConfig(t)
	cfg.MaxConnections = 1
	db := connect(t, cfg)
	show := func(expr string) string {
		t.Helper()
		var got string
		if err := db.Pool().QueryRow(ctx, "SELECT coalesce("+expr+", '')").Scan(&got); err != nil {
			t.Fatalf("select %s: %v", expr, err)
		}
		return got
	}

	const value = `o'brien"; DROP TABLE users; --`
	if err := db.SetSessionVar(ctx, "app.current_user", value); err != nil {
		t.Fatalf("SetSessionVar: %v", err)
	}
	if got := show("current_setting('app.current_user', true)"); got != value {
		t.Errorf("session var = %q, want %q", got, value)
	}
	if err := db.ResetSessionVar(ctx, "app.current_user"); err != nil {
		t.Fatalf("ResetSessionVar: %v", err)
	}
	if got := show("current_setting('app.current_user', true)"); got != "" {
		t.Errorf("session var after reset = %q, want it empty", got)
	}

	const role = "norm_e2e_session_role"
	if _, err := db.Pool().Exec(ctx, "DROP ROLE IF EXISTS "+role); err != nil {
		t.Fatalf("drop role: %v", err)
	}
	if _, err := db.Pool().Exec(ctx, "CREATE ROLE "+role); err != nil {
		t.Fatalf("create role: %v", err)
	}
	login := show("current_user::text")
	if err := db.SetRole(ctx, role); err != nil {
		t.Fatalf("SetRole: %v", err)
	}
	if got := show("current_user::text"); got != role {
		t.Errorf("current_user = %s, want %s", got, role)
	}
	if err := db.ResetRole(ctx); err != nil {
		t.Fatalf("ResetRole: %v", err)
	}
	if got := show("current_user::text"); got != login {
		t.Errorf("current_user after reset = %s, want %s", got, login)
	}
	if _, err := db.Pool().Exec(ctx, "DROP ROLE "+role); err != nil {
		t.Errorf("drop role: %v", err)
	}
}

func TestSessionVarAndRoleErrors(t *testing.T) {
	ctx := testCtx(t)
	db := connect(t, baseConfig(t))
	for name, err := range map[string]error{
		"SetSessionVar":   db.SetSessionVar(ctx, "no_such_setting", "x"),
		"ResetSessionVar": db.ResetSessionVar(ctx, "no_such_setting"),
		"SetRole":         db.SetRole(ctx, "no_such_role"),
	} {
		if oe, ok := errors.AsType[*kintsnorm.ORMError](err); !ok || oe.Code != kintsnorm.ErrCodeInternal {
			t.Errorf("%s: got %v, want an internal ORMError", name, err)
		}
	}
}
