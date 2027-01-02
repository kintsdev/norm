package norm

import (
	"context"
	"testing"
)

func TestExecInsertReturningIntoMapSlice(t *testing.T) {
	kn := &KintsNorm{}
	f := &fakeExec{rows: [][]any{{int64(1)}}, fields: []string{"id"}}
	qb := (&QueryBuilder{kn: kn, exec: f}).Table("users").Insert("name").Values("a").Returning("id")
	var out []map[string]any
	n, err := qb.ExecInsert(context.Background(), &out)
	if err != nil || n != 1 {
		t.Fatalf("err=%v n=%d", err, n)
	}
	if len(out) != 1 || out[0]["id"].(int64) != 1 {
		t.Fatalf("out=%v", out)
	}
}

func TestExecUpdateReturningIntoMapSlice(t *testing.T) {
	kn := &KintsNorm{}
	f := &fakeExec{rows: [][]any{{int64(1)}}, fields: []string{"id"}}
	qb := (&QueryBuilder{kn: kn, exec: f}).Table("users").Set("name = ?", "b").Where("id = ?", 1).Returning("id")
	var out []map[string]any
	n, err := qb.ExecUpdate(context.Background(), &out)
	if err != nil || n != 1 {
		t.Fatalf("err=%v n=%d", err, n)
	}
	if len(out) != 1 || out[0]["id"].(int64) != 1 {
		t.Fatalf("out=%v", out)
	}
}
