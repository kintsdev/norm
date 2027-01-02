// Package benchmarks compares norm with GORM and hand-written pgx on one table.
// It is a separate module so GORM never becomes a dependency of norm.
package benchmarks

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/kintsdev/norm"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const (
	maxConns  = 8
	seedRows  = 1000
	batchSize = 500
	// synchronous_commit=off keeps WAL fsync time from hiding the client cost of writes.
	defaultDSN = "host=127.0.0.1 port=5432 user=postgres password=postgres dbname=norm_bench sslmode=disable synchronous_commit=off"
)

var (
	kn       *norm.KintsNorm
	gormDB   *gorm.DB
	variants []variant
	keySeq   atomic.Int64
)

func TestMain(m *testing.M) {
	code, err := run(m)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		code = 1
	}
	os.Exit(code)
}

func run(m *testing.M) (int, error) {
	dsn := os.Getenv("BENCH_DSN")
	if dsn == "" {
		dsn = defaultDSN
	}
	var err error
	kn, err = norm.NewWithConnString(dsn + " pool_max_conns=" + strconv.Itoa(maxConns))
	if err != nil {
		return 0, err
	}
	defer kn.Close() //nolint:errcheck
	if err := kn.AutoMigrate(&User{}); err != nil {
		return 0, err
	}
	gormDB, err = openGorm(dsn, &gorm.Config{})
	if err != nil {
		return 0, err
	}
	tuned, err := openGorm(dsn, &gorm.Config{SkipDefaultTransaction: true, PrepareStmt: true})
	if err != nil {
		return 0, err
	}
	variants = []variant{pgxVariant(kn.Pool()), normVariant(kn), gormVariant("gorm", gormDB), gormVariant("gorm-tuned", tuned)}
	return m.Run(), nil
}

func openGorm(dsn string, cfg *gorm.Config) (*gorm.DB, error) {
	cfg.Logger = logger.Discard
	db, err := gorm.Open(postgres.Open(dsn), cfg)
	if err != nil {
		return nil, err
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	sqlDB.SetMaxOpenConns(maxConns)
	sqlDB.SetMaxIdleConns(maxConns)
	return db, nil
}

func nextKey() string { return "u" + strconv.FormatInt(keySeq.Add(1), 10) }

// reset truncates users and loads n fresh rows with ids 1..n.
func reset(b *testing.B, n int) {
	b.Helper()
	ctx := context.Background()
	if _, err := kn.Pool().Exec(ctx, "TRUNCATE users RESTART IDENTITY"); err != nil {
		b.Fatal(err)
	}
	_, err := kn.Pool().CopyFrom(ctx, pgx.Identifier{"users"}, []string{"email", "username", "password", "version"},
		pgx.CopyFromSlice(n, func(int) ([]any, error) {
			key := nextKey()
			return []any{key, key, "pw", int64(0)}, nil
		}))
	if err != nil {
		b.Fatal(err)
	}
	if _, err := kn.Pool().Exec(ctx, "VACUUM ANALYZE users"); err != nil {
		b.Fatal(err)
	}
}

// each runs op for every variant on a freshly seeded table. prepare returns the timed step.
func each(b *testing.B, prepare func(b *testing.B, v variant) func() error) {
	for _, v := range variants {
		b.Run(v.name, func(b *testing.B) {
			reset(b, seedRows)
			step := prepare(b, v)
			b.ReportAllocs()
			for b.Loop() {
				if err := step(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func checkGetByID(ctx context.Context, v variant, id int64) error {
	email, err := v.getByID(ctx, id)
	if err == nil && email == "" {
		return fmt.Errorf("%s: row %d came back empty", v.name, id)
	}
	return err
}

func BenchmarkGetByID(b *testing.B) {
	each(b, func(b *testing.B, v variant) func() error {
		return func() error { return checkGetByID(b.Context(), v, 500) }
	})
}

func BenchmarkGetByIDParallel(b *testing.B) {
	for _, v := range variants {
		b.Run(v.name, func(b *testing.B) {
			reset(b, seedRows)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if err := checkGetByID(b.Context(), v, 500); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}

func benchmarkFind(b *testing.B, limit int) {
	each(b, func(b *testing.B, v variant) func() error {
		return func() error {
			n, err := v.find(b.Context(), limit)
			if err == nil && n != limit {
				return fmt.Errorf("%s: got %d rows, want %d", v.name, n, limit)
			}
			return err
		}
	})
}

func BenchmarkFind100(b *testing.B)  { benchmarkFind(b, 100) }
func BenchmarkFind1000(b *testing.B) { benchmarkFind(b, 1000) }

func BenchmarkFindPage25(b *testing.B) {
	each(b, func(b *testing.B, v variant) func() error {
		return func() error {
			n, total, err := v.findPage(b.Context(), 25, 50)
			if err == nil && (n != 25 || total != seedRows) {
				return fmt.Errorf("%s: got %d rows of %d", v.name, n, total)
			}
			return err
		}
	})
}

func BenchmarkInsert(b *testing.B) {
	each(b, func(b *testing.B, v variant) func() error {
		return func() error { return v.insert(b.Context(), nextKey()) }
	})
}

func BenchmarkInsertTx(b *testing.B) {
	each(b, func(b *testing.B, v variant) func() error {
		return func() error { return v.insertTx(b.Context(), nextKey()) }
	})
}

func BenchmarkUpdate(b *testing.B) {
	each(b, func(b *testing.B, v variant) func() error {
		step, err := v.update(b.Context(), 500)
		if err != nil {
			b.Fatal(err)
		}
		return step
	})
}

func BenchmarkUpdatePartial(b *testing.B) {
	each(b, func(b *testing.B, v variant) func() error {
		return func() error { return v.updatePartial(b.Context(), 500, nextKey()) }
	})
}

func BenchmarkUpsertExisting(b *testing.B) {
	each(b, func(b *testing.B, v variant) func() error {
		key := nextKey()
		if err := v.upsert(b.Context(), key); err != nil {
			b.Fatal(err)
		}
		return func() error { return v.upsert(b.Context(), key) }
	})
}

// BenchmarkBulkInsert500 covers every bulk path each library offers, since they use different SQL.
func BenchmarkBulkInsert500(b *testing.B) {
	repo := norm.NewRepository[User](kn)
	normBatch := func() []*User {
		batch := make([]*User, batchSize)
		for i := range batch {
			key := nextKey()
			batch[i] = &User{Email: key, Username: key, Password: "pw", IsActive: true}
		}
		return batch
	}
	paths := []struct {
		name string
		run  func(ctx context.Context) error
	}{
		{"norm-CreateBatch", func(ctx context.Context) error { return repo.CreateBatch(ctx, normBatch()) }},
		{"norm-CopyFrom", func(ctx context.Context) error {
			_, err := repo.CreateCopyFrom(ctx, normBatch(), "email", "username", "password", "is_active", "version")
			return err
		}},
		{"gorm-Create", func(ctx context.Context) error {
			batch := make([]gormUser, batchSize)
			for i := range batch {
				key := nextKey()
				batch[i] = gormUser{Email: key, Username: key, Password: "pw", IsActive: true}
			}
			return gormDB.WithContext(ctx).Create(&batch).Error
		}},
	}
	for _, p := range paths {
		b.Run(p.name, func(b *testing.B) {
			reset(b, 0)
			b.ReportAllocs()
			for b.Loop() {
				if err := p.run(b.Context()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
