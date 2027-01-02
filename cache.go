package norm

import (
	"context"
	"encoding/json"
	"reflect"
	"strconv"
	"time"
)

// Cache provides optional read-through/write-through hooks
type Cache interface {
	Get(ctx context.Context, key string) ([]byte, bool, error)
	Set(ctx context.Context, key string, value []byte, ttl time.Duration) error
	Invalidate(ctx context.Context, keys ...string) error
}

// NoopCache is a default no-op cache implementation
type NoopCache struct{}

func (NoopCache) Get(ctx context.Context, key string) ([]byte, bool, error) { return nil, false, nil }
func (NoopCache) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return nil
}
func (NoopCache) Invalidate(ctx context.Context, keys ...string) error { return nil }

// invalidateCache drops keys after a write; a cache that fails must not fail the write
func (kn *KintsNorm) invalidateCache(ctx context.Context, keys []string) {
	if kn.cache != nil && len(keys) > 0 {
		_ = kn.cache.Invalidate(ctx, keys...)
	}
}

// encodeCachedRows writes rows as JSON in which integer columns, and only they, are numbers without
// a fraction or exponent, so that decodeCachedRows can tell int64 from float64
func encodeCachedRows(rows []map[string]any) ([]byte, error) {
	encoded := make([]map[string]json.RawMessage, len(rows))
	for i, row := range rows {
		encoded[i] = make(map[string]json.RawMessage, len(row))
		for column, value := range row {
			data, err := json.Marshal(value)
			if err != nil {
				return nil, err
			}
			if v := reflect.ValueOf(value); !v.CanInt() && !v.CanUint() && isInteger(data) {
				data = append(data, ".0"...)
			}
			encoded[i][column] = data
		}
	}
	return json.Marshal(encoded)
}

func decodeCachedRows(data []byte) ([]map[string]any, error) {
	var encoded []map[string]json.RawMessage
	if err := json.Unmarshal(data, &encoded); err != nil {
		return nil, err
	}
	rows := make([]map[string]any, len(encoded))
	for i, row := range encoded {
		rows[i] = make(map[string]any, len(row))
		for column, data := range row {
			if n, err := strconv.ParseInt(string(data), 10, 64); err == nil {
				rows[i][column] = n
				continue
			}
			var value any
			if err := json.Unmarshal(data, &value); err != nil {
				return nil, err
			}
			rows[i][column] = value
		}
	}
	return rows, nil
}

func isInteger(data []byte) bool {
	_, err := strconv.ParseInt(string(data), 10, 64)
	return err == nil
}
