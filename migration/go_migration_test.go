package migration

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestGoMigrationRegistry_Register(t *testing.T) {
	up := func(context.Context, pgx.Tx) error { return nil }
	r := NewGoMigrationRegistry()
	if err := r.Register(GoMigration{Version: 1, Up: up}); err != nil {
		t.Fatal(err)
	}
	for want, m := range map[string]GoMigration{
		"version must be > 0":     {Up: up},
		"Up function is required": {Version: 2},
		"already registered":      {Version: 1, Up: up},
	} {
		if err := r.Register(m); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("got %v, want %q", err, want)
		}
	}
	defer func() {
		if recover() == nil {
			t.Errorf("MustRegister did not panic")
		}
	}()
	r.MustRegister(GoMigration{Version: 1, Up: up})
}
