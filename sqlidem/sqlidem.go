// Package sqlidem adapts database/sql to pgidem.DB.
//
// The driver must accept PostgreSQL's $1-style placeholders, as
// github.com/jackc/pgx/v5/stdlib and github.com/lib/pq do.
package sqlidem

import (
	"context"
	"database/sql"
	"errors"

	"github.com/Gliese436/pgidem"
)

// Querier is satisfied by *sql.Tx, *sql.Conn and *sql.DB.
type Querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// Wrap adapts q. Pass a *sql.Tx to pgidem.Store.Do; a *sql.DB is only
// suitable for Store.Cleanup.
func Wrap(q Querier) pgidem.DB { return db{q} }

type db struct{ q Querier }

func (d db) QueryRow(ctx context.Context, query string, args ...any) pgidem.Row {
	return row{d.q.QueryRowContext(ctx, query, args...)}
}

func (d db) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	res, err := d.q.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

type row struct{ r *sql.Row }

func (r row) Scan(dest ...any) error {
	err := r.r.Scan(dest...)
	if errors.Is(err, sql.ErrNoRows) {
		return pgidem.ErrNoRows
	}
	return err
}
