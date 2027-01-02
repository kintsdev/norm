package e2e

import (
	"testing"
	"time"

	kintsnorm "github.com/kintsdev/norm"
)

type relBook struct {
	ID        int64      `db:"id" norm:"primary_key,auto_increment"`
	AuthorID  int64      `db:"author_id"`
	DeletedAt *time.Time `db:"deleted_at"`
}

func TestRelationsLeaveOutSoftDeletedRows(t *testing.T) {
	db := connect(t, freshDatabase(t))
	ctx := testCtx(t)
	if err := db.AutoMigrate(&relBook{}); err != nil {
		t.Fatal(err)
	}
	books := []*relBook{{AuthorID: 1}, {AuthorID: 1}, {AuthorID: 2}}
	repo := kintsnorm.NewRepository[relBook](db)
	if err := repo.CreateBatch(ctx, books); err != nil {
		t.Fatal(err)
	}
	if err := repo.SoftDelete(ctx, books[0].ID); err != nil {
		t.Fatal(err)
	}

	got := map[int64]int{}
	authors := []*int64{new(int64(1)), new(int64(2))}
	err := kintsnorm.EagerLoadMany(ctx, db, authors, func(id *int64) any { return *id }, "author_id",
		func(id *int64, books []*relBook) { got[*id] = len(books) })
	if err != nil || got[1] != 1 || got[2] != 1 {
		t.Errorf("eager: %v, err %v", got, err)
	}
	if lazy, err := kintsnorm.LazyLoadMany[relBook](ctx, db, 1, "author_id"); err != nil || len(lazy) != 1 {
		t.Errorf("lazy: %d books, err %v", len(lazy), err)
	}
}
