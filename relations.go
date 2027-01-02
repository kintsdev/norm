package norm

import (
	"context"
	"database/sql/driver"
	"fmt"
	"reflect"
	"strings"

	core "github.com/kintsdev/norm/internal/core"
)

// EagerLoadMany loads related rows of type R for the given parents of type T using childForeignKey.
// getParentID extracts the parent id used to match against childForeignKey.
// It groups children by childForeignKey matching each parent's id and invokes set(parent, children).
// Soft-deleted children are left out.
func EagerLoadMany[T any, R any](ctx context.Context, kn *KintsNorm, parents []*T, getParentID func(*T) any, childForeignKey string, set func(parent *T, children []*R)) error {
	if len(parents) == 0 {
		return nil
	}
	fk, ok := core.StructMapper(reflect.TypeFor[R]()).FieldsByColumn[strings.ToLower(childForeignKey)]
	if !ok {
		return fmt.Errorf("child foreign key column not found in struct: %s", childForeignKey)
	}
	ids := make([]any, len(parents))
	for i, p := range parents {
		ids[i] = getParentID(p)
	}
	foreignKey := func(child *R) reflect.Value { return reflect.ValueOf(child).Elem().FieldByIndex(fk.Index) }

	// Integers are compared as such. One array holds them all, so that the statement is the same for
	// any number of parents.
	if numbers, ok := integers(ids); ok && integerType(reflect.TypeFor[R]().FieldByIndex(fk.Index).Type) {
		children, err := childrenOf[R](ctx, kn, RawCond(childForeignKey+" = ANY(?)", numbers))
		if err != nil {
			return err
		}
		groups := groupBy(children, len(parents), func(child *R) int64 { return indirect(foreignKey(child)).Int() })
		for i, p := range parents {
			set(p, groups[numbers[i]])
		}
		return nil
	}

	children, err := childrenOf[R](ctx, kn, In(childForeignKey, ids))
	if err != nil {
		return err
	}
	// Text makes ids of different types comparable, such as a string and a *uuid.UUID
	text := func(id reflect.Value) string { return fmt.Sprint(indirect(id)) }
	groups := groupBy(children, len(parents), func(child *R) string { return text(foreignKey(child)) })
	for i, p := range parents {
		set(p, groups[text(reflect.ValueOf(ids[i]))])
	}
	return nil
}

func childrenOf[R any](ctx context.Context, kn *KintsNorm, condition Condition) ([]R, error) {
	var children []R
	err := kn.Model((*R)(nil)).WhereCond(condition).Find(ctx, &children)
	return children, err
}

// groupBy returns pointers to the values of each key, in their order. All groups share one array.
func groupBy[K comparable, V any](values []V, keys int, key func(*V) K) map[K][]*V {
	sizes := make(map[K]int, keys)
	for i := range values {
		sizes[key(&values[i])]++
	}
	groups := make(map[K][]*V, len(sizes))
	free := make([]*V, len(values))
	for i := range values {
		k := key(&values[i])
		group, ok := groups[k]
		if !ok {
			n := sizes[k]
			group, free = free[:0:n], free[n:]
		}
		groups[k] = append(group, &values[i])
	}
	return groups
}

// integers returns ids as numbers, if all of them are signed integers or pointers to one. Types with
// a Value method may be something else in the database.
func integers(ids []any) ([]int64, bool) {
	numbers := make([]int64, len(ids))
	for i, id := range ids {
		v := indirect(reflect.ValueOf(id))
		if _, converts := id.(driver.Valuer); converts || !v.CanInt() {
			return nil, false
		}
		numbers[i] = v.Int()
	}
	return numbers, true
}

func integerType(t reflect.Type) bool { return reflect.Zero(core.Deref(t)).CanInt() }

// indirect follows pointers up to a nil one
func indirect(v reflect.Value) reflect.Value {
	for v.Kind() == reflect.Pointer && !v.IsNil() {
		v = v.Elem()
	}
	return v
}

// LazyLoadMany loads children by a single parent ID via childForeignKey, without soft-deleted ones
func LazyLoadMany[R any](ctx context.Context, kn *KintsNorm, parentID any, childForeignKey string) ([]*R, error) {
	children, err := childrenOf[R](ctx, kn, Condition{Expr: childForeignKey + " = ?", Args: []any{parentID}})
	if err != nil {
		return nil, err
	}
	return pointers(children), nil
}
