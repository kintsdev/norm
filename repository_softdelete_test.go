package norm

import (
	"context"
	"testing"
)

type softUser struct {
	ID        int64  `db:"id" norm:"primary_key"`
	DeletedAt *int64 `db:"deleted_at"`
}

func TestSoftDeleteGuards(t *testing.T) {
	kn := &KintsNorm{}
	r := &repo[softUser]{kn: kn, exec: &fakeExec{}}
	if err := r.SoftDelete(context.Background(), 1); err != nil {
		t.Fatalf("soft delete with field should pass: %v", err)
	}
	if _, err := r.SoftDeleteAll(context.Background()); err != nil {
		t.Fatalf("soft delete all: %v", err)
	}
	if err := r.Restore(context.Background(), 1); err != nil {
		t.Fatalf("restore: %v", err)
	}
}
