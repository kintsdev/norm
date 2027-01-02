package norm

import (
	"context"
	"testing"
)

type sUser struct {
	ID   int64  `db:"id"`
	Name string `db:"name"`
}

func TestFind_StructScan(t *testing.T) {
	kn := &KintsNorm{}
	ex := &fakeExec{rows: [][]any{{int64(1), "a"}, {int64(2), "b"}}, fields: []string{"id", "name"}}
	qb := (&QueryBuilder{kn: kn, exec: ex}).Table("users").Select("id", "name")
	var out []sUser
	if err := qb.Find(context.Background(), &out); err != nil {
		t.Fatalf("find: %v", err)
	}
	if len(out) != 2 || out[0].Name != "a" || out[1].ID != 2 {
		t.Fatalf("out=%v", out)
	}
}
