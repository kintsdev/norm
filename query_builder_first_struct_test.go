package norm

import (
	"context"
	"testing"
)

type fsUser struct {
	ID   int64  `db:"id"`
	Name string `db:"name"`
}

func TestFirst_StructPtrDest(t *testing.T) {
	kn := &KintsNorm{}
	ex := &fakeExec{rows: [][]any{{int64(7), "x"}}, fields: []string{"id", "name"}}
	qb := (&QueryBuilder{kn: kn, exec: ex}).Table("users").Select("id", "name").OrderBy("id ASC")
	var u fsUser
	if err := qb.First(context.Background(), &u); err != nil {
		t.Fatalf("first: %v", err)
	}
	if u.ID != 7 || u.Name != "x" {
		t.Fatalf("got %+v", u)
	}
}
