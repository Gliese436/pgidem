package pgidem_test

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/pgxidem"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// These examples need a PostgreSQL server, so they are compiled but not run.

func ExampleNew() {
	store, err := pgidem.New(pgidem.Config{
		// 32 or more random bytes, the same on every instance.
		Secret: []byte(os.Getenv("IDEMPOTENCY_SECRET")),
		// Fail fast on a duplicate of a request that is still running,
		// instead of holding a pooled connection while it waits.
		LockTimeout: 5 * time.Millisecond,
	})
	if err != nil {
		log.Fatal(err)
	}
	_ = store
}

// A handler for POST /orders. The order and its idempotency key commit or
// roll back together, so a retried request either replays the stored
// response or runs again from the start.
func ExampleStore_Do() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	store, err := pgidem.New(pgidem.Config{Secret: []byte(os.Getenv("IDEMPOTENCY_SECRET")), LockTimeout: 5 * time.Millisecond})
	if err != nil {
		log.Fatal(err)
	}

	http.HandleFunc("POST /orders", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Item     string `json:"item"`
			Quantity int    `json:"quantity"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		canonical, _ := json.Marshal(req) // the same request always gives the same bytes

		tx, err := pool.Begin(r.Context())
		if err != nil {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

		res, err := store.Do(r.Context(), pgxidem.Wrap(tx), pgidem.Key{
			Subject: r.Header.Get("X-User-ID"),
			Value:   r.Header.Get("Idempotency-Key"),
			Scope:   "orders.create",
			Request: canonical,
		}, func(ctx context.Context) (pgidem.Response, error) {
			var id int64
			if err := tx.QueryRow(ctx, `INSERT INTO orders (item, quantity) VALUES ($1, $2) RETURNING id`,
				req.Item, req.Quantity).Scan(&id); err != nil {
				return pgidem.Response{}, err
			}
			body, _ := json.Marshal(map[string]int64{"id": id})
			return pgidem.Response{Status: http.StatusCreated, Body: body}, nil
		})
		switch {
		case errors.Is(err, pgidem.ErrInvalidKey):
			http.Error(w, "missing or invalid Idempotency-Key", http.StatusBadRequest)
			return
		case errors.Is(err, pgidem.ErrConflict):
			http.Error(w, "Idempotency-Key reused with a different request", http.StatusUnprocessableEntity)
			return
		case errors.Is(err, pgidem.ErrInProgress):
			w.Header().Set("Retry-After", "1")
			http.Error(w, "a request with this key is in progress", http.StatusConflict)
			return
		case errors.Is(err, pgidem.ErrNotPrimary):
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		case err != nil:
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		if err := tx.Commit(ctx); err != nil {
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Idempotent-Replayed", strconv.FormatBool(res.Replayed))
		w.WriteHeader(res.Status)
		_, _ = w.Write(res.Body)
	})
}

// A batch request with one key per item runs once as a whole. Responses come
// back in the order of the keys.
func ExampleStore_DoMany() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	store, err := pgidem.New(pgidem.Config{Secret: []byte(os.Getenv("IDEMPOTENCY_SECRET"))})
	if err != nil {
		log.Fatal(err)
	}

	items := []string{"item-a", "item-b"}
	keys := []pgidem.Key{
		{Subject: "user-1", Value: "batch-7-a", Scope: "orders.create", Request: []byte(items[0])},
		{Subject: "user-1", Value: "batch-7-b", Scope: "orders.create", Request: []byte(items[1])},
	}
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		results, err := store.DoMany(ctx, pgxidem.Wrap(tx), keys, func(ctx context.Context) ([]pgidem.Response, error) {
			out := make([]pgidem.Response, len(items))
			for i, item := range items {
				if _, err := tx.Exec(ctx, `INSERT INTO orders (item, quantity) VALUES ($1, 1)`, item); err != nil {
					return nil, err
				}
				out[i] = pgidem.Response{Status: http.StatusCreated}
			}
			return out, nil
		})
		if err != nil {
			return err // BeginFunc rolls back
		}
		for i, res := range results {
			log.Printf("%s: %d (replayed %v)", items[i], res.Status, res.Replayed)
		}
		return nil // BeginFunc commits
	})
	if err != nil {
		log.Fatal(err)
	}
}

// Check runs once at startup and reports a read-only server or a table
// that does not match schema.SQL.
func ExampleStore_Check() {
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
		log.Fatal(err) // ErrNotPrimary, ErrNoTable or ErrBadSchema
	}
}

// Cleanup runs periodically and deletes expired keys in batches until none
// are left.
func ExampleStore_Cleanup() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	store, err := pgidem.New(pgidem.Config{Secret: []byte(os.Getenv("IDEMPOTENCY_SECRET"))})
	if err != nil {
		log.Fatal(err)
	}

	const batch = 1000
	for range time.Tick(time.Minute) {
		for {
			n, err := store.Cleanup(ctx, pgxidem.Wrap(pool), batch)
			if err != nil {
				log.Print(err)
				break
			}
			if n < batch {
				break
			}
		}
	}
}
