package norm

import "time"

// Metrics receives what norm measures. Its methods are called from many goroutines.
type Metrics interface {
	// QueryDuration is called for every statement, also for one that fails
	QueryDuration(duration time.Duration, query string)
	// ConnectionCount is never called.
	//
	// Deprecated: read the statistics of the pool with Pool().Stat().
	ConnectionCount(active, idle int32)
	// ErrorCount is called for every statement that fails, with the kind of the error: connection,
	// duplicate, constraint, transaction, validation, invalid_column, invalid_function, invalid_cast,
	// string_too_long or other
	ErrorCount(errorType string)
	// Circuit breaker metrics
	CircuitStateChanged(state string)
}

// NoopMetrics is a default no-op metrics collector
type NoopMetrics struct{}

func (NoopMetrics) QueryDuration(duration time.Duration, query string) {}
func (NoopMetrics) ConnectionCount(active, idle int32)                 {}
func (NoopMetrics) ErrorCount(errorType string)                        {}
func (NoopMetrics) CircuitStateChanged(state string)                   {}
