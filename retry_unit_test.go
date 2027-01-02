package norm

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

var transientErr = &pgconn.PgError{Code: "40001"} // serialization failure

// Test withRetry attempts logic without requiring DB
func TestWithRetry_SucceedsOnLaterAttempt(t *testing.T) {
	kn := &KintsNorm{config: &Config{RetryAttempts: 3, RetryBackoff: 10 * time.Millisecond}}
	attempts := 0
	err := kn.withRetry(context.Background(), func() error {
		attempts++
		if attempts < 3 {
			return transientErr
		}
		return nil
	})
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts)
	}
}

func TestWithRetry_NoRetryWhenAttemptsZero(t *testing.T) {
	kn := &KintsNorm{config: &Config{RetryAttempts: 0}}
	attempts := 0
	err := kn.withRetry(context.Background(), func() error {
		attempts++
		return errors.New("fail")
	})
	if err == nil {
		t.Fatalf("expected error")
	}
	if attempts != 1 {
		t.Fatalf("expected single call when no retry, got %d", attempts)
	}
}

func TestWithRetry_OnlyTransientErrors(t *testing.T) {
	kn := &KintsNorm{config: &Config{RetryAttempts: 3}}
	for name, tt := range map[string]struct {
		err   error
		calls int
	}{
		"deadlock":             {&pgconn.PgError{Code: "40P01"}, 3},
		"connection lost":      {io.ErrUnexpectedEOF, 3},
		"server shutting down": {wrapPgError(&pgconn.PgError{Code: "57P01"}, "", nil), 3},
		"duplicate key":        {&pgconn.PgError{Code: "23505"}, 1},
		"syntax error":         {&pgconn.PgError{Code: "42601"}, 1},
		"other":                {errors.New("x"), 1},
	} {
		calls := 0
		if err := kn.withRetry(context.Background(), func() error { calls++; return tt.err }); err != tt.err || calls != tt.calls {
			t.Errorf("%s: %d calls, want %d, err %v", name, calls, tt.calls, err)
		}
	}
}

func TestWithRetry_KeepsTheErrorWhenTheContextEnds(t *testing.T) {
	kn := &KintsNorm{config: &Config{RetryAttempts: 3, RetryBackoff: time.Hour}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := kn.withRetry(ctx, func() error { return transientErr }); err != transientErr {
		t.Errorf("got %v, want the error of the operation", err)
	}
}

func TestRetryDelay(t *testing.T) {
	for _, tt := range []struct {
		backoff time.Duration
		attempt int
		base    time.Duration
	}{
		{0, 1, 0},
		{1, 1, 1}, // used to panic
		{100 * time.Millisecond, 1, 100 * time.Millisecond},
		{100 * time.Millisecond, 3, 400 * time.Millisecond},
		{time.Second, 200, 5 * time.Second}, // used to overflow
		{time.Hour, 1, 5 * time.Second},
	} {
		for range 50 {
			if got := retryDelay(tt.backoff, tt.attempt); got < tt.base*3/4 || got > tt.base*5/4 {
				t.Fatalf("retryDelay(%v, %d) = %v, want %v +/- 25%%", tt.backoff, tt.attempt, got, tt.base)
			}
		}
	}
}
