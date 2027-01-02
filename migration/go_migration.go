package migration

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/jackc/pgx/v5"
)

// GoMigration represents a single Go-based migration with up/down functions.
type GoMigration struct {
	Version     int64
	Description string
	Up          func(ctx context.Context, tx pgx.Tx) error
	Down        func(ctx context.Context, tx pgx.Tx) error
}

// GoMigrationRegistry holds registered Go-based migrations.
type GoMigrationRegistry struct {
	migrations map[int64]GoMigration
}

// NewGoMigrationRegistry creates an empty migration registry.
func NewGoMigrationRegistry() *GoMigrationRegistry {
	return &GoMigrationRegistry{migrations: make(map[int64]GoMigration)}
}

// Register adds a Go migration to the registry. Returns an error if the version is already registered.
func (r *GoMigrationRegistry) Register(m GoMigration) error {
	if m.Version <= 0 {
		return errors.New("migration version must be > 0")
	}
	if m.Up == nil {
		return fmt.Errorf("migration %d: Up function is required", m.Version)
	}
	if _, exists := r.migrations[m.Version]; exists {
		return fmt.Errorf("migration %d already registered", m.Version)
	}
	r.migrations[m.Version] = m
	return nil
}

// MustRegister is like Register but panics on error.
func (r *GoMigrationRegistry) MustRegister(m GoMigration) {
	if err := r.Register(m); err != nil {
		panic(err)
	}
}

// MigrateUpGo applies pending Go-based migrations in ascending version order.
func (m *Migrator) MigrateUpGo(ctx context.Context, registry *GoMigrationRegistry) error {
	if registry == nil || len(registry.migrations) == 0 {
		return nil
	}
	return m.locked(ctx, func(tx pgx.Tx) error {
		applied, err := appliedVersions(ctx, tx)
		if err != nil {
			return err
		}
		for _, v := range slices.Sorted(maps.Keys(registry.migrations)) {
			if slices.Contains(applied, v) {
				continue
			}
			mig := registry.migrations[v]
			if err := mig.Up(ctx, tx); err != nil {
				return fmt.Errorf("go migration %d (%s) up failed: %w", v, cmp.Or(mig.Description, "unnamed"), err)
			}
			if err := recordVersion(ctx, tx, v, fmt.Sprintf("go:%d:%s", v, mig.Description)); err != nil {
				return err
			}
		}
		return nil
	})
}

// MigrateDownGo rolls back the last N applied Go-based migrations in descending version order.
func (m *Migrator) MigrateDownGo(ctx context.Context, registry *GoMigrationRegistry, steps int) error {
	if registry == nil || len(registry.migrations) == 0 {
		return nil
	}
	return m.locked(ctx, func(tx pgx.Tx) error {
		applied, err := appliedVersions(ctx, tx)
		if err != nil {
			return err
		}
		// versions of other kinds of migrations are left alone
		applied = slices.DeleteFunc(applied, func(v int64) bool { _, ok := registry.migrations[v]; return !ok })
		for _, v := range applied[:min(max(steps, 1), len(applied))] {
			mig := registry.migrations[v]
			if mig.Down == nil {
				return fmt.Errorf("go migration %d: Down function not provided, cannot rollback", v)
			}
			if err := mig.Down(ctx, tx); err != nil {
				return fmt.Errorf("go migration %d (%s) down failed: %w", v, cmp.Or(mig.Description, "unnamed"), err)
			}
			if err := removeVersion(ctx, tx, v); err != nil {
				return err
			}
		}
		return nil
	})
}
