package norm

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestCircuitBreaker_Transitions(t *testing.T) {
	var states []string
	cb := newCircuitBreaker(circuitBreakerConfig{failureThreshold: 2, openTimeout: 50 * time.Millisecond, halfOpenMaxInFlight: 1, onStateChange: func(s string) { states = append(states, s) }})

	// two failures -> open
	if err := cb.before(); err != nil {
		t.Fatalf("before: %v", err)
	}
	cb.after(errors.New("x"))
	if err := cb.before(); err != nil {
		t.Fatalf("before2: %v", err)
	}
	cb.after(errors.New("x"))
	if err := cb.before(); err == nil {
		t.Fatalf("expected open error")
	}

	// wait and move to half-open
	time.Sleep(60 * time.Millisecond)
	if err := cb.before(); err != nil {
		t.Fatalf("half-open before: %v", err)
	}
	// successful trial -> closed
	cb.after(nil)
	if err := cb.before(); err != nil {
		t.Fatalf("closed again: %v", err)
	}
}

func TestCircuitBreaker_CountsOnlyAnUnavailableDatabase(t *testing.T) {
	for name, tt := range map[string]struct {
		err  error
		open bool
	}{
		"duplicate key":     {&pgconn.PgError{Code: "23505"}, false},
		"syntax error":      {&pgconn.PgError{Code: "42601"}, false},
		"no rows":           {pgx.ErrNoRows, false},
		"wrong argument":    {errors.New("unable to encode"), false},
		"canceled":          {fmt.Errorf("timeout: %w", context.Canceled), false},
		"deadline":          {context.DeadlineExceeded, true},
		"statement timeout": {&pgconn.PgError{Code: "57014"}, true},
		"shutdown":          {&pgconn.PgError{Code: "57P01"}, true},
		"too many clients":  {&pgconn.PgError{Code: "53300"}, true},
		"connection reset":  {&net.OpError{Op: "read", Err: syscall.ECONNRESET}, true},
		"connection closed": {io.ErrUnexpectedEOF, true},
		"wrapped":           {wrapPgError(&pgconn.PgError{Code: "08006"}, "", nil), true},
	} {
		cb := newCircuitBreaker(circuitBreakerConfig{failureThreshold: 2, openTimeout: time.Hour})
		for range 2 {
			if err := cb.before(); err != nil {
				t.Fatal(err)
			}
			cb.done(tt.err)
		}
		if open := cb.before() != nil; open != tt.open {
			t.Errorf("%s: circuit open = %v, want %v", name, open, tt.open)
		}
	}
}

func halfOpenBreaker(t *testing.T) *circuitBreaker {
	t.Helper()
	cb := newCircuitBreaker(circuitBreakerConfig{failureThreshold: 1, openTimeout: 20 * time.Millisecond})
	_ = cb.before()
	cb.after(errors.New("x"))
	time.Sleep(25 * time.Millisecond)
	return cb
}

func TestCircuitBreaker_TrialsThatNeverReportExpire(t *testing.T) {
	cb := halfOpenBreaker(t)
	if err := cb.before(); err != nil {
		t.Fatalf("first trial: %v", err)
	}
	if cb.before() == nil {
		t.Fatal("a second trial was let through at once")
	}
	time.Sleep(25 * time.Millisecond)
	if err := cb.before(); err != nil {
		t.Errorf("the lost trial blocks the circuit forever: %v", err)
	}
}

func TestCircuitBreaker_CanceledTrialFreesItsSlot(t *testing.T) {
	cb := halfOpenBreaker(t)
	if err := cb.before(); err != nil {
		t.Fatal(err)
	}
	cb.done(context.Canceled)
	if cb.state != stateHalfOpen {
		t.Errorf("state is %s, want it unchanged", cb.state)
	}
	if err := cb.before(); err != nil {
		t.Errorf("slot still taken: %v", err)
	}
}

func TestCircuitBreaker_CallbackMayUseTheBreaker(t *testing.T) {
	var cb *circuitBreaker
	var states []string
	cb = newCircuitBreaker(circuitBreakerConfig{failureThreshold: 1, openTimeout: time.Hour, onStateChange: func(s string) {
		states = append(states, s)
		_ = cb.before()
	}})
	done := make(chan struct{})
	go func() {
		defer close(done)
		cb.after(errors.New("x"))
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the callback deadlocks")
	}
	if len(states) != 1 || states[0] != "open" {
		t.Errorf("states %v, want [open]", states)
	}
}

// errRows fails while rows are read, like most failing statements do
type errRows struct {
	okRows
	err error
}

func (r errRows) Err() error { return r.err }

func TestBreakerExecuter_SeesErrorsOfRows(t *testing.T) {
	kn := &KintsNorm{}
	kn.breaker = newCircuitBreaker(circuitBreakerConfig{failureThreshold: 1, openTimeout: time.Hour})
	rows := &rowsWithAfter{Rows: errRows{err: io.ErrUnexpectedEOF}, after: kn.breaker.done}
	rows.Next()
	rows.Close()
	if kn.breaker.failures != 1 || kn.breaker.state != stateOpen {
		t.Errorf("failures %d, state %s, want the lost connection counted once", kn.breaker.failures, kn.breaker.state)
	}
}
