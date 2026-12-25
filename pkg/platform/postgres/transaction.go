package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type (
	Querier interface {
		Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
		Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
		QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	}

	Transactor struct {
		pool *pgxpool.Pool
	}

	txKey struct{}
)

func NewTransactor(pool *pgxpool.Pool) *Transactor {
	return &Transactor{pool: pool}
}

// WithinTx membawa transaksi lewat ctx; panggilan bersarang ikut transaksi terluar.
func (t *Transactor) WithinTx(ctx context.Context, fn func(ctx context.Context) error) error {
	_, ok := TxFromContext(ctx)
	if ok {
		return fn(ctx)
	}
	return pgx.BeginFunc(ctx, t.pool, func(tx pgx.Tx) error {
		return fn(context.WithValue(ctx, txKey{}, tx))
	})
}

func TxFromContext(ctx context.Context) (tx pgx.Tx, ok bool) {
	tx, ok = ctx.Value(txKey{}).(pgx.Tx)
	return
}

// Conn memakai transaksi di ctx bila ada, selain itu pool.
func Conn(ctx context.Context, pool *pgxpool.Pool) Querier {
	tx, ok := TxFromContext(ctx)
	if ok {
		return tx
	}
	return pool
}
