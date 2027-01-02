package norm

import (
	"context"
	"errors"
	"sync"
	"time"
)

// simple circuit breaker implementation (closed -> open -> half-open -> closed)

type circuitState string

const (
	stateClosed   circuitState = "closed"
	stateOpen     circuitState = "open"
	stateHalfOpen circuitState = "half_open"
)

type circuitBreakerConfig struct {
	failureThreshold    int
	openTimeout         time.Duration
	halfOpenMaxInFlight int
	onStateChange       func(state string)
}

type circuitBreaker struct {
	mu       sync.Mutex
	state    circuitState
	failures int
	openedAt time.Time
	trials   []time.Time // start times of the calls let through while half-open
	cfg      circuitBreakerConfig
}

var errCircuitOpen = errors.New("circuit breaker is open")

func newCircuitBreaker(cfg circuitBreakerConfig) *circuitBreaker {
	cfg.halfOpenMaxInFlight = max(cfg.halfOpenMaxInFlight, 1)
	return &circuitBreaker{state: stateClosed, cfg: cfg}
}

// update runs fn under the lock and reports a state change after releasing it, so that the
// callback may use the breaker
func (cb *circuitBreaker) update(fn func()) {
	cb.mu.Lock()
	old := cb.state
	fn()
	state := cb.state
	cb.mu.Unlock()
	if state != old && cb.cfg.onStateChange != nil {
		cb.cfg.onStateChange(string(state))
	}
}

// before must be called right before an operation is attempted
func (cb *circuitBreaker) before() (err error) {
	cb.update(func() {
		now := time.Now()
		if cb.state == stateOpen && now.Sub(cb.openedAt) >= cb.cfg.openTimeout {
			cb.state = stateHalfOpen
			cb.trials = nil
		}
		switch cb.state {
		case stateOpen:
			err = errCircuitOpen
		case stateHalfOpen:
			// limit trial calls; one that never reports back, such as an unscanned row, expires
			if len(cb.trials) > 0 && now.Sub(cb.trials[0]) >= cb.cfg.openTimeout {
				cb.trials = cb.trials[1:]
			}
			if len(cb.trials) >= cb.cfg.halfOpenMaxInFlight {
				err = errCircuitOpen
				return
			}
			cb.trials = append(cb.trials, now)
		}
	})
	return err
}

// after must be called exactly once after an operation completes; an error counts as a failure
func (cb *circuitBreaker) after(opErr error) {
	cb.update(func() {
		switch {
		case cb.state == stateOpen:
			// a call from before the circuit opened
		case opErr == nil:
			cb.state = stateClosed
			cb.failures = 0
		default:
			cb.failures++
			if cb.state == stateHalfOpen || cb.failures >= cb.cfg.failureThreshold {
				cb.state = stateOpen
				cb.openedAt = time.Now()
			}
		}
	})
}

// done reports the outcome of a database call. Only a database that is unreachable or unable to
// work is a failure; a statement it rejected shows that it works.
func (cb *circuitBreaker) done(err error) {
	switch {
	case errors.Is(err, context.Canceled):
		// the caller gave up, which says nothing about the database
		cb.update(func() {
			if len(cb.trials) > 0 {
				cb.trials = cb.trials[1:]
			}
		})
	case isUnavailable(err):
		cb.after(err)
	default:
		cb.after(nil)
	}
}
