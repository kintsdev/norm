package e2e

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	kintsnorm "github.com/kintsdev/norm"
)

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func baseConfig(t *testing.T) *kintsnorm.Config {
	t.Helper()
	return &kintsnorm.Config{
		Host:     getenvDefault("PGHOST", "127.0.0.1"),
		Port:     atoiPort(t, getenvDefault("PGPORT", "5432")),
		Database: getenvDefault("PGDATABASE", "postgres"),
		Username: getenvDefault("PGUSER", "postgres"),
		Password: getenvDefault("PGPASSWORD", "postgres"),
	}
}

func connect(t *testing.T, cfg *kintsnorm.Config, opts ...kintsnorm.Option) *kintsnorm.KintsNorm {
	t.Helper()
	db, err := kintsnorm.New(cfg, opts...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// freshDatabase creates an empty database for one test, so that migration tests see only their own
// tables, and returns a config for it.
func freshDatabase(t *testing.T) *kintsnorm.Config {
	t.Helper()
	ctx := testCtx(t)
	name := fmt.Sprintf("norm_e2e_%d", time.Now().UnixNano())
	if _, err := kn.Pool().Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		if _, err := kn.Pool().Exec(context.Background(), "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Errorf("drop database: %v", err)
		}
	})
	cfg := baseConfig(t)
	cfg.Database = name
	return cfg
}

// readOnlyReplica points the read pool at the same database through sessions that refuse writes,
// which is how a real replica reacts to them.
func readOnlyReplica(cfg *kintsnorm.Config) string {
	return fmt.Sprintf("host=%s port=%d dbname=%s user=%s password=%s sslmode=disable application_name=replica options='-c default_transaction_read_only=on'",
		cfg.Host, cfg.Port, cfg.Database, cfg.Username, cfg.Password)
}

func mustExec(t *testing.T, db *kintsnorm.KintsNorm, statements ...string) {
	t.Helper()
	for _, s := range statements {
		if _, err := db.Pool().Exec(testCtx(t), s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
}

func queryOne[T any](t *testing.T, db *kintsnorm.KintsNorm, sql string, args ...any) T {
	t.Helper()
	var v T
	if err := db.Pool().QueryRow(testCtx(t), sql, args...).Scan(&v); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return v
}

func wantCode(t *testing.T, err error, code kintsnorm.ErrorCode) {
	t.Helper()
	var oe *kintsnorm.ORMError
	if !errors.As(err, &oe) || oe.Code != code {
		t.Errorf("got error %v (%T), want an ORMError with code %d", err, err, code)
	}
}

func wantErrorContaining(t *testing.T, err error, part string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), part) {
		t.Errorf("got error %v, want one containing %q", err, part)
	}
}
