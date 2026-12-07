package pgxidem_test

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"time"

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

// An application with its own request pipeline opens the transaction,
// checks the caller's current permissions, and only then calls Do. A replay
// therefore passes the same checks as the first request, while conditions
// that only the first execution must meet stay inside fn and are not
// applied again. It needs a PostgreSQL server, so it is compiled but not run.
func Example_ownTransaction() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	// The table lives in the application's own schema, created by its
	// migrations from schema.SQL("app.idempotency_keys").
	store, err := pgidem.New(pgidem.Config{
		Table:  "app.idempotency_keys",
		Secret: []byte(os.Getenv("IDEMPOTENCY_SECRET")),
		TTL:    24 * time.Hour,
	})
	if err != nil {
		log.Fatal(err)
	}

	userID, roomID, key := "8d0c...", "room-1", "client-key-1"
	body := []byte(`{"plan":"day"}`) // canonical form of the validated input

	status, respBody, err := func() (int, []byte, error) {
		tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			return 0, nil, err
		}
		defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

		// 1. Checks that a replay must pass too: session, membership, role.
		// 2. Do claims the key in the same transaction.
		res, err := store.Do(ctx, pgxidem.Wrap(tx), pgidem.Key{
			Subject: userID,                                 // keys are per user
			Value:   key,                                    // the Idempotency-Key header
			Scope:   "orders.create",                        // the route
			Request: append([]byte(roomID+"\x00"), body...), // reusing the key for other input is ErrConflict
		}, func(ctx context.Context) (pgidem.Response, error) {
			// 3. Runs once per key: first-execution checks and the write.
			if _, err := tx.Exec(ctx, `INSERT INTO app.orders (room_id, plan) VALUES ($1, 'day')`, roomID); err != nil {
				return pgidem.Response{}, err // rolled back, nothing stored
			}
			return pgidem.Response{Status: http.StatusCreated, Body: []byte(`{"id":1}`)}, nil
		})
		if err != nil {
			return 0, nil, err
		}
		// res.Replayed reports a stored response.
		return res.Status, res.Body, tx.Commit(ctx)
	}()
	switch {
	case errors.Is(err, pgidem.ErrConflict):
		status = http.StatusConflict // same key, different request
	case errors.Is(err, pgidem.ErrInProgress), errors.Is(err, pgidem.ErrRetry):
		status = http.StatusServiceUnavailable // nothing ran; retry later
	case err != nil:
		log.Fatal(err)
	}
	log.Println(status, string(respBody))

	// Periodically, from one place or every instance:
	if _, err := store.Cleanup(ctx, pgxidem.Wrap(pool), 500); err != nil {
		log.Println(err)
	}
}
