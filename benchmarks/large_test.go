package benchmarks

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/kintsdev/norm"
)

// The Large benchmarks use tables of BENCH_LARGE_ROWS rows, such as 10000000, and are skipped without
// it. They read and write them in calls of largeBatch rows.
var largeRows, _ = strconv.Atoi(os.Getenv("BENCH_LARGE_ROWS"))

const largeBatch = 10_000

// seedLarge fills users with ids 1..largeRows. That takes minutes, so it keeps the rows of an earlier
// benchmark and only removes what that one added. The checkpoint gives every benchmark the same start:
// the first change of a page after it costs more.
func seedLarge(b *testing.B) {
	b.Helper()
	if largeRows == 0 {
		b.Skip("BENCH_LARGE_ROWS is not set")
	}
	exec := func(sql string) {
		if _, err := kn.Pool().Exec(b.Context(), sql); err != nil {
			b.Fatal(err)
		}
	}
	exec(fmt.Sprintf("DELETE FROM users WHERE id > %d", largeRows))
	var rows int
	if err := kn.Pool().QueryRow(b.Context(), "SELECT COUNT(*) FROM users WHERE username LIKE 'user %'").Scan(&rows); err != nil {
		b.Fatal(err)
	}
	if rows != largeRows {
		exec("TRUNCATE users RESTART IDENTITY")
		exec(fmt.Sprintf("INSERT INTO users (email, username, password, version) SELECT 'user ' || i, 'user ' || i, 'pw', 0 FROM generate_series(1, %d) i", largeRows))
		exec("VACUUM ANALYZE users")
	}
	exec("CHECKPOINT")
}

// eachLarge runs op with random ids. Every variant gets others, or the first one would load the pages
// for the rest.
func eachLarge(b *testing.B, op func(ctx context.Context, v variant, id int64) error) {
	eachSeeded(b, seedLarge, func(b *testing.B, v variant) func() error {
		return func() error { return op(b.Context(), v, 1+rand.Int64N(int64(largeRows))) }
	})
}

func BenchmarkLargeGetByID(b *testing.B) { eachLarge(b, checkGetByID) }

// BenchmarkLargeKeysetPage100 reads the 100 rows after a random id.
func BenchmarkLargeKeysetPage100(b *testing.B) {
	eachLarge(b, func(ctx context.Context, v variant, id int64) error {
		_, _, err := v.findAfter(ctx, id, 100)
		return err
	})
}

func BenchmarkLargeFindPage25(b *testing.B) {
	eachLarge(b, func(ctx context.Context, v variant, _ int64) error {
		n, total, err := v.findPage(ctx, 25, 50)
		if err == nil && (n != 25 || total != int64(largeRows)) {
			return fmt.Errorf("%s: got %d rows of %d", v.name, n, total)
		}
		return err
	})
}

func BenchmarkLargeInsert(b *testing.B) {
	eachLarge(b, func(ctx context.Context, v variant, _ int64) error { return v.insert(ctx, nextKey()) })
}

func BenchmarkLargeUpdatePartial(b *testing.B) {
	eachLarge(b, func(ctx context.Context, v variant, id int64) error { return v.updatePartial(ctx, id, "pw2") })
}

// BenchmarkLargeFindTenth loads a tenth of the table into one slice.
func BenchmarkLargeFindTenth(b *testing.B) {
	eachLarge(b, func(ctx context.Context, v variant, _ int64) error {
		n, err := v.find(ctx, largeRows/10)
		if err == nil && n != largeRows/10 {
			return fmt.Errorf("%s: got %d rows", v.name, n)
		}
		return err
	})
}

// BenchmarkLargeReadAll reads the whole table, page by page.
func BenchmarkLargeReadAll(b *testing.B) {
	eachLarge(b, func(ctx context.Context, v variant, _ int64) error {
		total, last := 0, int64(0)
		for {
			n, id, err := v.findAfter(ctx, last, largeBatch)
			if err != nil {
				return err
			}
			if n == 0 {
				break
			}
			total, last = total+n, id
		}
		if total != largeRows {
			return fmt.Errorf("%s: read %d rows", v.name, total)
		}
		return nil
	})
}

// BenchmarkLargeWriteAll fills an empty posts table, with one call for every largeBatch rows.
func BenchmarkLargeWriteAll(b *testing.B) {
	repo := norm.NewRepository[Post](kn)
	columns := []string{"author_id", "title"}
	// every write gets new structs, as in a program that has just read its input
	posts := func(from int) []*Post {
		batch := make([]Post, largeBatch)
		pointers := make([]*Post, largeBatch)
		for i := range batch {
			batch[i] = Post{AuthorID: int64(from+i)/postsPerAuthor + 1, Title: "a post"}
			pointers[i] = &batch[i]
		}
		return pointers
	}
	paths := []struct {
		name  string
		write func(ctx context.Context, from int) error
	}{
		{"pgx-CopyFrom", func(ctx context.Context, from int) error {
			batch := posts(from)
			_, err := kn.Pool().CopyFrom(ctx, pgx.Identifier{"posts"}, columns, pgx.CopyFromSlice(len(batch), func(i int) ([]any, error) {
				return []any{batch[i].AuthorID, batch[i].Title}, nil
			}))
			return err
		}},
		{"norm-CopyFrom", func(ctx context.Context, from int) error {
			_, err := repo.CreateCopyFrom(ctx, posts(from), columns...)
			return err
		}},
		{"norm-CreateBatch", func(ctx context.Context, from int) error { return repo.CreateBatch(ctx, posts(from)) }},
		{"gorm-CreateInBatches", func(ctx context.Context, from int) error {
			batch := make([]gormPost, largeBatch)
			for i := range batch {
				batch[i] = gormPost{AuthorID: int64(from+i)/postsPerAuthor + 1, Title: "a post"}
			}
			return gormDB.WithContext(ctx).CreateInBatches(&batch, 1000).Error
		}},
	}
	for _, p := range paths {
		b.Run(p.name, func(b *testing.B) {
			if largeRows == 0 {
				b.Skip("BENCH_LARGE_ROWS is not set")
			}
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				for _, sql := range []string{"TRUNCATE posts RESTART IDENTITY", "CHECKPOINT"} { // so that no write pays for another
					if _, err := kn.Pool().Exec(b.Context(), sql); err != nil {
						b.Fatal(err)
					}
				}
				b.StartTimer()
				for from := 0; from < largeRows; from += largeBatch {
					if err := p.write(b.Context(), from); err != nil {
						b.Fatal(err)
					}
				}
			}
			var rows int
			if err := kn.Pool().QueryRow(b.Context(), "SELECT COUNT(*) FROM posts").Scan(&rows); err != nil || rows != largeRows {
				b.Fatalf("%s wrote %d rows, err %v", p.name, rows, err)
			}
		})
	}
}
