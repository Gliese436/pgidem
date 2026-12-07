package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/httpidem"
	"github.com/Gliese436/pgidem/pgxidem"
	"github.com/Gliese436/pgidem/schema"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type pgxTx struct {
	pgidem.DB
	tx pgx.Tx
}

func (t pgxTx) Commit(ctx context.Context) error   { return t.tx.Commit(ctx) }
func (t pgxTx) Rollback(ctx context.Context) error { return t.tx.Rollback(ctx) }

func main() {
	ctx := context.Background()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	ddl, err := schema.SQL("pgidem_keys")
	if err != nil {
		log.Fatal(err)
	}
	if _, err := pool.Exec(ctx, ddl); err != nil {
		log.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS payments (
		id bigserial PRIMARY KEY, user_id text NOT NULL, created_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		log.Fatal(err)
	}

	store, err := pgidem.New(pgidem.Config{
		Secret:           []byte("0123456789abcdef0123456789abcdef"),
		TTL:              24 * time.Hour,
		LockTimeout:      5 * time.Millisecond,
		MaxResponseBytes: 1 << 20,
	})
	if err != nil {
		log.Fatal(err)
	}

	go store.RunCleanup(ctx, pgxidem.Wrap(pool), time.Minute, 500, func(err error) {
		log.Printf("cleanup error: %v", err)
	})

	mw := httpidem.Middleware(httpidem.Config{
		Store: store,
		BeginTx: func(ctx context.Context) (httpidem.Tx, error) {
			tx, err := pool.Begin(ctx)
			if err != nil {
				return nil, err
			}
			return pgxTx{pgxidem.Wrap(tx), tx}, nil
		},
		Subject: func(r *http.Request) (string, error) {
			if sub := r.Header.Get("X-User-ID"); sub != "" {
				return sub, nil
			}
			return "anonymous", nil
		},
	})

	mux := http.NewServeMux()
	mux.Handle("POST /payments", mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The middleware's transaction: the payment is committed together
		// with the key and the stored response, or not at all.
		tx, ok := httpidem.TxFromContext(r.Context())
		if !ok {
			http.Error(w, "Idempotency-Key header is required", http.StatusBadRequest)
			return
		}
		var id int64
		if err := tx.QueryRow(r.Context(), `INSERT INTO payments (user_id) VALUES ($1) RETURNING id`,
			r.Header.Get("X-User-ID")).Scan(&id); err != nil {
			// A 5xx answer rolls the transaction back and is not stored.
			http.Error(w, "payment failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "charged", "payment_id": id})
	})))

	log.Println("listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", mux))
}
