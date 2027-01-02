package norm

import (
	"context"

	"github.com/jackc/pgx/v5"
)

type TxOptions struct{}

type TxManager interface {
	WithTransaction(ctx context.Context, fn func(tx Transaction) error) error
	BeginTx(ctx context.Context, opts *TxOptions) (Transaction, error)
}

type Transaction interface {
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
	Repository() Repository[map[string]any]
	Exec() dbExecuter
	Query() *QueryBuilder
}

type txManager struct{ kn *KintsNorm }

func (kn *KintsNorm) Tx() TxManager { return &txManager{kn: kn} }

type txImpl struct {
	kn         *KintsNorm
	tx         pgx.Tx
	invalidate []string // cache keys to drop once the transaction has committed
}

func (m *txManager) WithTransaction(ctx context.Context, fn func(tx Transaction) error) error {
	tx, err := m.BeginTx(ctx, &TxOptions{})
	if err != nil {
		return err
	}
	// runs however fn ends, also on a panic, and does nothing after a commit
	defer func() { _ = tx.Rollback(ctx) }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (m *txManager) BeginTx(ctx context.Context, opts *TxOptions) (Transaction, error) {
	tx, err := m.kn.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &txImpl{kn: m.kn, tx: tx}, nil
}

func (t *txImpl) Commit(ctx context.Context) error {
	if err := t.tx.Commit(ctx); err != nil {
		return wrapPgError(err, "COMMIT", nil) // deferred constraints fail here
	}
	t.kn.invalidateCache(ctx, t.invalidate)
	return nil
}

func (t *txImpl) Rollback(ctx context.Context) error { return t.tx.Rollback(ctx) }

func (t *txImpl) Repository() Repository[map[string]any] {
	return NewRepositoryWithExecutor[map[string]any](t.kn, t.tx)
}

func (t *txImpl) Exec() dbExecuter { return t.kn.guard(t.tx) }

func (t *txImpl) Query() *QueryBuilder { return &QueryBuilder{kn: t.kn, exec: t.Exec(), tx: t} }
