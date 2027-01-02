package norm

import (
	"math"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestCachedRowsKeepNumberTypes(t *testing.T) {
	numeric := pgtype.Numeric{}
	if err := numeric.Scan("12"); err != nil {
		t.Fatal(err)
	}
	rows := []map[string]any{{
		"id": int64(math.MaxInt64), "small": int32(-3), "float": float64(5), "fraction": 1.5, "huge": 1e300,
		"text": "7", "null": nil, "yes": true, "numeric": numeric, "doc": map[string]any{"n": float64(1), "l": []any{float64(2)}},
	}}
	data, err := encodeCachedRows(rows)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeCachedRows(data)
	if err != nil {
		t.Fatal(err)
	}
	want := []map[string]any{{
		"id": int64(math.MaxInt64), "small": int64(-3), "float": float64(5), "fraction": 1.5, "huge": 1e300,
		"text": "7", "null": nil, "yes": true, "numeric": float64(12), "doc": map[string]any{"n": float64(1), "l": []any{float64(2)}},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got  %#v\nwant %#v", got, want)
	}
	if _, err := encodeCachedRows([]map[string]any{{"a": math.NaN()}}); err == nil {
		t.Error("NaN was cached")
	}
	if _, err := decodeCachedRows([]byte("{")); err == nil {
		t.Error("broken data was accepted")
	}
}
