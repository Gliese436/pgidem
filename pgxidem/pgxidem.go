// Package pgxidem adapts pgx v5 to pgidem.DB.
package pgxidem

import (
	"context"
	"errors"

	"github.com/Gliese436/pgidem"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Querier is satisfied by pgx.Tx, *pgx.Conn, *pgxpool.Pool and *pgxpool.Conn.
type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Wrap adapts q. Pass a pgx.Tx (or a connection inside a transaction) to
// pgidem.Store.Do; a pool is only suitable for Store.Cleanup.
func Wrap(q Querier) pgidem.DB { return db{q} }

type db struct{ q Querier }

func (d db) QueryRow(ctx context.Context, sql string, args ...any) pgidem.Row {
	return row{d.q.QueryRow(ctx, sql, args...)}
}

func (d db) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	tag, err := d.q.Exec(ctx, sql, args...)
	return tag.RowsAffected(), err
}

type row struct{ r pgx.Row }

func (r row) Scan(dest ...any) error {
	err := r.r.Scan(dest...)
	if errors.Is(err, pgx.ErrNoRows) {
		return pgidem.ErrNoRows
	}
	return err
}
