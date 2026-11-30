package pgxidem_test

import (
	"context"
	"log"
	"os"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/pgxidem"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Wrap a pgx.Tx for Do, and the pool itself for Cleanup and Check. It needs a
// PostgreSQL server, so it is compiled but not run.
func ExampleWrap() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	store, err := pgidem.New(pgidem.Config{Secret: []byte(os.Getenv("IDEMPOTENCY_SECRET"))})
	if err != nil {
		log.Fatal(err)
	}
	if err := store.Check(ctx, pgxidem.Wrap(pool)); err != nil {
		log.Fatal(err)
	}

	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		_, err := store.Do(ctx, pgxidem.Wrap(tx), pgidem.Key{Subject: "user-1", Value: "key-1", Scope: "coupons.redeem"},
			func(ctx context.Context) (pgidem.Response, error) {
				if _, err := tx.Exec(ctx, `UPDATE coupons SET redeemed = true WHERE code = $1`, "WELCOME"); err != nil {
					return pgidem.Response{}, err
				}
				return pgidem.Response{Status: 200}, nil
			})
		return err
	})
	if err != nil {
		log.Fatal(err)
	}
}
