package sqlidem_test

import (
	"context"
	"database/sql"
	"log"
	"os"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/sqlidem"
	_ "github.com/jackc/pgx/v5/stdlib" // or github.com/lib/pq
)

// Wrap a *sql.Tx for Do. It needs a PostgreSQL server, so it is compiled but
// not run.
func ExampleWrap() {
	ctx := context.Background()
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	store, err := pgidem.New(pgidem.Config{Secret: []byte(os.Getenv("IDEMPOTENCY_SECRET"))})
	if err != nil {
		log.Fatal(err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer tx.Rollback() //nolint:errcheck // no-op after commit
	res, err := store.Do(ctx, sqlidem.Wrap(tx), pgidem.Key{Subject: "user-1", Value: "key-1", Scope: "coupons.redeem"},
		func(ctx context.Context) (pgidem.Response, error) {
			if _, err := tx.ExecContext(ctx, `UPDATE coupons SET redeemed = true WHERE code = $1`, "WELCOME"); err != nil {
				return pgidem.Response{}, err
			}
			return pgidem.Response{Status: 200}, nil
		})
	if err != nil {
		log.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		log.Fatal(err)
	}
	log.Printf("status %d, replayed %v", res.Status, res.Replayed)
}
