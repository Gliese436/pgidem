package fiberidem_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/fiberidem"
	"github.com/Gliese436/pgidem/pgxidem"
	"github.com/Gliese436/pgidem/schema"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type e2eTx struct {
	pgidem.DB
	tx pgx.Tx
}

func (t e2eTx) Commit(ctx context.Context) error   { return t.tx.Commit(ctx) }
func (t e2eTx) Rollback(ctx context.Context) error { return t.tx.Rollback(ctx) }

func TestFiberIdemE2E(t *testing.T) {
	dsn := os.Getenv("PGIDEM_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("PGIDEM_TEST_DATABASE_URL not set")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	table := fmt.Sprintf("pgidem_fiber_e2e_%d", time.Now().UnixNano())
	ddl, err := schema.SQL(table)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+table)
	})

	store, err := pgidem.New(pgidem.Config{
		Table:            table,
		Secret:           []byte("0123456789abcdef0123456789abcdef"),
		TTL:              time.Minute,
		MaxResponseBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int32
	app := fiber.New()
	app.Post("/payments", fiberidem.Middleware(fiberidem.Config{
		Store: store,
		BeginTx: func(ctx context.Context) (fiberidem.Tx, error) {
			tx, err := pool.Begin(ctx)
			if err != nil {
				return nil, err
			}
			return e2eTx{pgxidem.Wrap(tx), tx}, nil
		},
		Subject: func(c *fiber.Ctx) (string, error) { return "e2e-user", nil },
	}), func(c *fiber.Ctx) error {
		n := calls.Add(1)
		return c.Status(fiber.StatusCreated).JSON(fiber.Map{"call": n})
	})

	doReq := func(key, body string) (int, string) {
		req := httptest.NewRequest(http.MethodPost, "/payments", bytes.NewBufferString(body))
		req.Header.Set("Idempotency-Key", key)
		req.Header.Set("Content-Type", "application/json")
		resp, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	// 1. First request
	code, body := doReq("fiber-e2e-1", `{"amount":100}`)
	if code != fiber.StatusCreated || body != `{"call":1}` {
		t.Fatalf("first: got (%d, %q), want (201, {\"call\":1})", code, body)
	}

	// 2. Retry with same key & body -> replayed
	code, body = doReq("fiber-e2e-1", `{"amount":100}`)
	if code != fiber.StatusCreated || body != `{"call":1}` {
		t.Fatalf("retry: got (%d, %q), want (201, {\"call\":1})", code, body)
	}
	if calls.Load() != 1 {
		t.Fatalf("handler called %d times, want 1", calls.Load())
	}

	// 3. Same key with different body -> 409 Conflict
	code, _ = doReq("fiber-e2e-1", `{"amount":200}`)
	if code != fiber.StatusConflict {
		t.Fatalf("conflict: got %d, want 409", code)
	}
}
