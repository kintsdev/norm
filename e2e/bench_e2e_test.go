package e2e

import (
	"context"
	"fmt"
	"testing"
	"time"

	kintsnorm "github.com/kintsdev/norm"
)

// Benchmarks below reuse global kn from TestMain in e2e_test.go

// BenchmarkE2E_InsertUsers measures end-to-end insert throughput via repository.Create.
func BenchmarkE2E_InsertUsers(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, _ = kn.Pool().Exec(ctx, "TRUNCATE users RESTART IDENTITY CASCADE")
	repo := kintsnorm.NewRepository[User](kn)
	// warm-up
	_ = repo.Create(ctx, &User{Email: "warm@example.com", Username: "warm", Password: "x"})
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = repo.Create(ctx, &User{Email: fmt.Sprintf("b%08d@example.com", i), Username: fmt.Sprintf("b%08d", i), Password: "x"})
	}
}

// BenchmarkE2E_FindPage measures repository pagination path including COUNT and SELECT.
func BenchmarkE2E_FindPage(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, _ = kn.Pool().Exec(ctx, "TRUNCATE users RESTART IDENTITY CASCADE")
	repo := kintsnorm.NewRepository[User](kn)
	// seed 200 users
	for i := range 200 {
		_ = repo.Create(ctx, &User{Email: fmt.Sprintf("p%04d@example.com", i), Username: fmt.Sprintf("p%04d", i), Password: "x", IsActive: i%2 == 0})
	}
	pr := kintsnorm.PageRequest{Limit: 25, Offset: 50, OrderBy: "id DESC"}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = repo.FindPage(ctx, pr)
	}
}

// BenchmarkE2E_GetByID measures reading a single row, where the fixed cost of a query weighs most.
func BenchmarkE2E_GetByID(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, _ = kn.Pool().Exec(ctx, "TRUNCATE users RESTART IDENTITY CASCADE")
	repo := kintsnorm.NewRepository[User](kn)
	if err := repo.Create(ctx, &User{Email: "one@example.com", Username: "one", Password: "x"}); err != nil {
		b.Fatal(err)
	}
	get := func(b *testing.B) {
		if _, err := repo.GetByID(ctx, 1); err != nil {
			b.Error(err)
		}
	}
	b.Run("serial", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			get(b)
		}
	})
	b.Run("parallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				get(b)
			}
		})
	})
}

// BenchmarkE2E_QueryBuilderScanStructs measures scanning into structs for a page-sized read.
func BenchmarkE2E_QueryBuilderScanStructs(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// ensure some rows exist
	var cnt int
	_ = kn.Pool().QueryRow(ctx, "select count(*) from users").Scan(&cnt)
	if cnt < 1000 {
		repo := kintsnorm.NewRepository[User](kn)
		for i := 0; i < 1000-cnt; i++ {
			_ = repo.Create(ctx, &User{Email: fmt.Sprintf("s%06d@example.com", i), Username: fmt.Sprintf("s%06d", i), Password: "x"})
		}
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var users []User
		_ = kn.Query().Table("users").OrderBy("id DESC").Limit(100).Find(ctx, &users)
	}
}

// BenchmarkE2E_CopyFrom measures bulk insert throughput using pgx CopyFrom.
func BenchmarkE2E_CopyFrom(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	_, _ = kn.Pool().Exec(ctx, "TRUNCATE users RESTART IDENTITY CASCADE")
	repo := kintsnorm.NewRepository[User](kn)
	// prepare batch entities of fixed size; body reused each iter
	batchSize := 500
	mkBatch := func(start int) []*User {
		out := make([]*User, 0, batchSize)
		for i := range batchSize {
			idx := start + i
			out = append(out, &User{Email: fmt.Sprintf("cf%08d@example.com", idx), Username: fmt.Sprintf("cf%08d", idx), Password: "pw"})
		}
		return out
	}
	// warm-up
	_ = repo.Create(ctx, &User{Email: "cf-warm@example.com", Username: "cf-warm", Password: "pw"})
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		batch := mkBatch(i * batchSize)
		_, _ = repo.CreateCopyFrom(ctx, batch, "email", "username", "password")
	}
}

// BenchmarkE2E_CreateBatch measures inserting many entities with one CreateBatch call.
func BenchmarkE2E_CreateBatch(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	_, _ = kn.Pool().Exec(ctx, "TRUNCATE users RESTART IDENTITY CASCADE")
	repo := kintsnorm.NewRepository[User](kn)
	n := 0
	for _, size := range []int{10, 100, 500} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				batch := make([]*User, size)
				for i := range batch {
					batch[i] = &User{Email: fmt.Sprintf("cb%08d@example.com", n), Username: fmt.Sprintf("cb%08d", n), Password: "pw"}
					n++
				}
				if err := repo.CreateBatch(ctx, batch); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// seedManyUsers fills users with 50k rows, so reading all of them costs visibly more than reading one.
func seedManyUsers(b *testing.B, ctx context.Context) {
	b.Helper()
	for _, sql := range []string{
		"TRUNCATE users RESTART IDENTITY CASCADE",
		"INSERT INTO users(email, username, password, is_active) SELECT 'm' || i || '@example.com', 'm' || i, 'pw', true FROM generate_series(1, 50000) i",
		"ANALYZE users",
	} {
		if _, err := kn.Pool().Exec(ctx, sql); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkE2E_Exists measures Repository.Exists when many rows match.
func BenchmarkE2E_Exists(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	seedManyUsers(b, ctx)
	repo := kintsnorm.NewRepository[User](kn)
	b.ReportAllocs()
	for b.Loop() {
		if ok, err := repo.Exists(ctx, kintsnorm.Eq("is_active", true)); err != nil || !ok {
			b.Fatal(ok, err)
		}
	}
}

// BenchmarkE2E_RawFirst measures Raw(...).First on a query that matches many rows.
func BenchmarkE2E_RawFirst(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	seedManyUsers(b, ctx)
	b.ReportAllocs()
	for b.Loop() {
		var u User
		if err := kn.Query().Raw("SELECT * FROM users WHERE is_active = ?", true).First(ctx, &u); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkE2E_Upsert measures INSERT ... ON CONFLICT DO UPDATE path.
func BenchmarkE2E_Upsert(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, _ = kn.Pool().Exec(ctx, "TRUNCATE users RESTART IDENTITY CASCADE")
	repo := kintsnorm.NewRepository[User](kn)
	// seed one
	_ = repo.Create(ctx, &User{Email: "up@example.com", Username: "up", Password: "x"})
	u := &User{Email: "up@example.com", Username: "up2", Password: "y"}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = repo.Upsert(ctx, u, []string{"email"}, []string{"username", "password"})
	}
}

// BenchmarkE2E_UpdatePartial measures partial update performance including on_update:now() handling.
func BenchmarkE2E_UpdatePartial(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, _ = kn.Pool().Exec(ctx, "TRUNCATE users RESTART IDENTITY CASCADE")
	repo := kintsnorm.NewRepository[User](kn)
	_ = repo.Create(ctx, &User{Email: "pp@example.com", Username: "pp", Password: "x"})
	// fetch id
	got, _ := repo.FindOne(ctx, kintsnorm.Eq("email", "pp@example.com"))
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = repo.UpdatePartial(ctx, got.ID, map[string]any{"username": fmt.Sprintf("pp%04d", i)})
	}
}

// BenchmarkE2E_TxCommit measures cost of beginning/committing a transaction performing a single insert.
func BenchmarkE2E_TxCommit(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, _ = kn.Pool().Exec(ctx, "TRUNCATE users RESTART IDENTITY CASCADE")
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = kn.Tx().WithTransaction(ctx, func(tx kintsnorm.Transaction) error {
			r := kintsnorm.NewRepositoryWithExecutor[User](kn, tx.Exec())
			return r.Create(ctx, &User{Email: fmt.Sprintf("tx%08d@example.com", i), Username: fmt.Sprintf("tx%08d", i), Password: "pw"})
		})
	}
}

// BenchmarkE2E_RawQueries measures basic Raw() DML/SELECT throughput.
func BenchmarkE2E_RawQueries(b *testing.B) {

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, _ = kn.Pool().Exec(ctx, "TRUNCATE calc_test")
	_ = kn.Query().Raw("CREATE TABLE IF NOT EXISTS calc_test(a int, b int)").Exec(ctx)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = kn.Query().Raw("INSERT INTO calc_test(a,b) VALUES(?,?)", 7, 5).Exec(ctx)
		var res []map[string]any
		_ = kn.Query().Raw("SELECT a + b AS s FROM calc_test").Find(ctx, &res)
	}
}
