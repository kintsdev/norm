package norm

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func newPool(ctx context.Context, cfg *Config) (*pgxpool.Pool, error) {
	if cfg == nil {
		return nil, errors.New("nil config")
	}
	conf, err := pgxpool.ParseConfig(cfg.ConnString())
	if err != nil {
		return nil, err
	}
	if cfg.MaxConnections > 0 {
		conf.MaxConns = cfg.MaxConnections
	}
	if cfg.MinConnections > 0 {
		conf.MinConns = cfg.MinConnections
	}
	if cfg.MaxConnLifetime > 0 {
		conf.MaxConnLifetime = cfg.MaxConnLifetime
	}
	if cfg.MaxConnIdleTime > 0 {
		conf.MaxConnIdleTime = cfg.MaxConnIdleTime
	}
	if cfg.HealthCheckPeriod > 0 {
		conf.HealthCheckPeriod = cfg.HealthCheckPeriod
	}
	if cfg.StatementCacheCapacity > 0 {
		conf.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
		conf.ConnConfig.StatementCacheCapacity = cfg.StatementCacheCapacity
	}

	pool, err := pgxpool.NewWithConfig(ctx, conf)
	if err != nil {
		return nil, err
	}
	return pool, nil
}

func newPoolFromConnString(ctx context.Context, connString string) (*pgxpool.Pool, error) {
	conf, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, conf)
	if err != nil {
		return nil, err
	}
	return pool, nil
}

func healthCheck(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return errors.New("nil pool")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var one int
	if err := pool.QueryRow(ctx, "select 1").Scan(&one); err != nil {
		return err
	}
	if one != 1 {
		return errors.New("health check failed")
	}
	return nil
}

// withRetry executes fn and repeats it on transient errors, as often as the config allows
func (kn *KintsNorm) withRetry(ctx context.Context, fn func() error) error {
	err := fn()
	if kn == nil || kn.config == nil {
		return err
	}
	// Circuit check is handled at executor-level; do not duplicate here
	for attempt := 1; attempt < kn.config.RetryAttempts && isTransient(err); attempt++ {
		select {
		case <-time.After(retryDelay(kn.config.RetryBackoff, attempt)):
		case <-ctx.Done():
			return err
		}
		err = fn()
	}
	return err
}

// retryDelay doubles the backoff with each attempt up to 5 seconds and varies it by 25%
func retryDelay(backoff time.Duration, attempt int) time.Duration {
	const limit = 5 * time.Second
	if backoff <= 0 {
		return 0
	}
	for ; attempt > 1 && backoff < limit; attempt-- {
		backoff *= 2
	}
	backoff = min(backoff, limit)
	return backoff - backoff/4 + rand.N(backoff/2+1)
}
