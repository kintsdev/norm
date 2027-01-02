package norm

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

type repoUser struct {
	ID        int64     `db:"id" norm:"primary_key,auto_increment"`
	Email     string    `db:"email"`
	UpdatedAt time.Time `db:"updated_at" norm:"on_update:now()"`
}

func TestRepo_TableName(t *testing.T) {
	r := &repo[repoUser]{}
	if r.tableName() != "repo_users" {
		t.Fatalf("table name: %s", r.tableName())
	}
}

// copyExec keeps the rows of a COPY
type copyExec struct {
	fakeExec
	rows [][]any
}

func (c *copyExec) CopyFrom(_ context.Context, _ pgx.Identifier, _ []string, src pgx.CopyFromSource) (int64, error) {
	for src.Next() {
		values, err := src.Values()
		if err != nil {
			return 0, err
		}
		c.rows = append(c.rows, slices.Clone(values))
	}
	return int64(len(c.rows)), src.Err()
}

func TestRepo_CreateCopyFromValues(t *testing.T) {
	ex := &copyExec{}
	r := NewRepositoryWithExecutor[repoUser](&KintsNorm{}, ex)
	users := []*repoUser{{ID: 1, Email: "a"}, {ID: 2, Email: "b"}}
	n, err := r.CreateCopyFrom(t.Context(), users, "email", "ID")
	if want := [][]any{{"a", int64(1)}, {"b", int64(2)}}; err != nil || n != 2 || !reflect.DeepEqual(ex.rows, want) {
		t.Errorf("%d rows %v, err %v, want %v", n, ex.rows, err, want)
	}
	var oe *ORMError
	if _, err := r.CreateCopyFrom(t.Context(), users, "unknown"); !errors.As(err, &oe) || oe.Code != ErrCodeInvalidColumn {
		t.Errorf("unknown column: %v", err)
	}
}
