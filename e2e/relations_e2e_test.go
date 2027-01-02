package e2e

import (
	"context"
	"database/sql/driver"
	"fmt"
	"reflect"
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

// publicID is a number in the program and a text in the database
type publicID int64

func (id publicID) Value() (driver.Value, error) { return fmt.Sprint("book-", int64(id)), nil }

func (id *publicID) Scan(value any) error {
	_, err := fmt.Sscanf(fmt.Sprint(value), "book-%d", id)
	return err
}

// child rows have a parent in two columns: parent_id int and parent_code text
type numberedChild[K any] struct {
	ID       int64 `db:"id"`
	ParentID K     `db:"parent_id"`
}

func (numberedChild[K]) TableName() string { return "children" }
func (c numberedChild[K]) id() int64       { return c.ID }

type codedChild[K any] struct {
	ID         int64 `db:"id"`
	ParentCode K     `db:"parent_code"`
}

func (codedChild[K]) TableName() string { return "children" }
func (c codedChild[K]) id() int64       { return c.ID }

// childIDs loads the children of parents with these ids and returns the ids of each one's children
func childIDs[R interface{ id() int64 }](foreignKey string, parents ...any) func(context.Context, *kintsnorm.KintsNorm) ([][]int64, error) {
	return func(ctx context.Context, db *kintsnorm.KintsNorm) ([][]int64, error) {
		pointers := make([]*any, len(parents))
		for i := range parents {
			pointers[i] = &parents[i]
		}
		var ids [][]int64
		err := kintsnorm.EagerLoadMany(ctx, db, pointers, func(id *any) any { return *id }, foreignKey, func(_ *any, children []*R) {
			var of []int64
			for _, c := range children {
				of = append(of, (*c).id())
			}
			ids = append(ids, of)
		})
		return ids, err
	}
}

func TestEagerLoadManyMatchesIDsOfAnyType(t *testing.T) {
	db := connect(t, freshDatabase(t))
	mustExec(t, db, "CREATE TABLE children (id int, parent_id int, parent_code text)",
		"INSERT INTO children VALUES (1, 1, 'book-1'), (2, 2, 'book-2'), (3, 1, 'book-1'), (4, NULL, NULL), (5, 9, 'book-9')")
	tests := map[string]func(context.Context, *kintsnorm.KintsNorm) ([][]int64, error){
		"integers":                childIDs[numberedChild[int64]]("parent_id", 1, int64(2), int16(3), new(int32(1))),
		"integers and a pointer":  childIDs[numberedChild[*int32]]("parent_id", 1, 2, 3, 1),
		"integers and unsigned":   childIDs[numberedChild[uint32]]("parent_id", 1, 2, 3, 1),
		"unsigned and integer":    childIDs[numberedChild[int]]("parent_id", uint(1), uint8(2), uint64(3), uint(1)),
		"texts and integer":       childIDs[numberedChild[int64]]("parent_id", "1", "2", "3", "1"),
		"mixed":                   childIDs[numberedChild[int64]]("parent_id", 1, "2", uint(3), 1),
		"texts":                   childIDs[codedChild[string]]("parent_code", "book-1", "book-2", "book-3", new("book-1")),
		"integers stored as text": childIDs[codedChild[publicID]]("parent_code", publicID(1), publicID(2), publicID(3), publicID(1)),
	}
	want := [][]int64{{1, 3}, {2}, nil, {1, 3}} // parent 3 has no children, and parent 1 is there twice
	for name, load := range tests {
		t.Run(name, func(t *testing.T) {
			if got, err := load(testCtx(t), db); err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("got children %v, want %v, err %v", got, want, err)
			}
		})
	}
	if _, err := childIDs[numberedChild[int64]]("parent", 1)(testCtx(t), db); err == nil {
		t.Error("no error for a foreign key that the struct does not have")
	}
	if _, err := childIDs[numberedChild[int64]]("parent_id", 1<<40)(testCtx(t), db); err == nil {
		t.Error("no error for an id that the column cannot hold")
	}
}
