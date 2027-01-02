package norm

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	core "github.com/kintsdev/norm/internal/core"
)

// EagerLoadMany loads related rows of type R for the given parents of type T using childForeignKey.
// getParentID extracts the parent id used to match against childForeignKey.
// It groups children by childForeignKey matching each parent's id and invokes set(parent, children).
func EagerLoadMany[T any, R any](ctx context.Context, kn *KintsNorm, parents []*T, getParentID func(*T) any, childForeignKey string, set func(parent *T, children []*R)) error {
	if len(parents) == 0 {
		return nil
	}
	rType := reflect.TypeFor[R]()
	fk, ok := core.StructMapper(rType).FieldsByColumn[strings.ToLower(childForeignKey)]
	if !ok {
		return fmt.Errorf("child foreign key column not found in struct: %s", childForeignKey)
	}
	ids := make([]any, 0, len(parents))
	for _, p := range parents {
		ids = append(ids, getParentID(p))
	}
	// Query children by IN
	var children []R
	if err := kn.Query().Table(tableName(rType)).WhereNamed(childForeignKey+" IN :ids", map[string]any{"ids": ids}).Find(ctx, &children); err != nil {
		return err
	}
	// Group by child FK
	groups := make(map[string][]*R)
	for i := range children {
		key := relationKey(reflect.ValueOf(&children[i]).Elem().FieldByIndex(fk.Index))
		groups[key] = append(groups[key], &children[i])
	}
	// Assign back
	for i, p := range parents {
		set(p, groups[relationKey(reflect.ValueOf(ids[i]))])
	}
	return nil
}

// relationKey makes ids comparable across types, such as int and *int64
func relationKey(id reflect.Value) string {
	for id.Kind() == reflect.Pointer && !id.IsNil() {
		id = id.Elem()
	}
	return fmt.Sprint(id)
}

// LazyLoadMany loads children by a single parent ID via childForeignKey
func LazyLoadMany[R any](ctx context.Context, kn *KintsNorm, parentID any, childForeignKey string) ([]*R, error) {
	var rows []R
	if err := kn.Query().Table(tableName(reflect.TypeFor[R]())).Where(childForeignKey+" = ?", parentID).Find(ctx, &rows); err != nil {
		return nil, err
	}
	out := make([]*R, 0, len(rows))
	for i := range rows {
		out = append(out, &rows[i])
	}
	return out, nil
}
