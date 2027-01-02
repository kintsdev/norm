package norm

import (
	"context"
	"testing"
)

type rUser struct {
	ID      int64  `db:"id" norm:"primary_key,auto_increment"`
	Name    string `db:"name"`
	Version int64  `db:"version" norm:"version"`
}

func TestRepo_Create_SQL(t *testing.T) {
	kn := &KintsNorm{}
	rex := &fakeExec{}
	r := &repo[rUser]{kn: kn, exec: rex}
	_ = r.Create(context.Background(), &rUser{ID: 10, Name: "a"})
	if rex.lastSQL != `INSERT INTO r_users ("name", "version") VALUES ($1, $2) RETURNING "id"` {
		t.Fatalf("sql=%s", rex.lastSQL)
	}
}

func TestRepo_UpdatePartial_SQL(t *testing.T) {
	kn := &KintsNorm{}
	rex := &fakeExec{}
	r := &repo[rUser]{kn: kn, exec: rex}
	_ = r.UpdatePartial(context.Background(), int64(1), map[string]any{"name": "b"})
	if rex.lastSQL != "UPDATE r_users SET \"name\" = $1, \"version\" = \"version\" + 1 WHERE \"id\" = $2" {
		t.Fatalf("sql=%s", rex.lastSQL)
	}
}
