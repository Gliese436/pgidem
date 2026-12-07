package fiberv3idem_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/fiberv3idem"
	"github.com/Gliese436/pgidem/pgxidem"
	"github.com/Gliese436/pgidem/schema"
	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5/pgxpool"
)

// newApp returns an app with handler behind the middleware at POST /items,
// on a table of its own. The test is skipped without a database.
func newApp(t *testing.T, onError func(fiber.Ctx, error) error, handler fiber.Handler) *fiber.App {
	t.Helper()
	dsn := os.Getenv("PGIDEM_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("PGIDEM_TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	table := fmt.Sprintf("pgidem_fiberv3_behavior_%d", time.Now().UnixNano())
	ddl, err := schema.SQL(table)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })
	store, err := pgidem.New(pgidem.Config{Table: table, Secret: []byte("0123456789abcdef0123456789abcdef")})
	if err != nil {
		t.Fatal(err)
	}

	app := fiber.New()
	app.Post("/items", fiberv3idem.Middleware(fiberv3idem.Config{
		Store: store,
		BeginTx: func(ctx context.Context) (fiberv3idem.Tx, error) {
			tx, err := pool.Begin(ctx)
			if err != nil {
				return nil, err
			}
			return e2eTx{pgxidem.Wrap(tx), tx}, nil
		},
		Subject: func(fiber.Ctx) (string, error) { return "user-1", nil },
		OnError: onError,
	}), handler)
	return app
}

// post sends body to /items under key and returns the response and its body.
func post(t *testing.T, app *fiber.App, key, body string) (*http.Response, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/items", strings.NewReader(body))
	req.Header.Set("Idempotency-Key", key)
	resp, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b)
}

// A retry gets every value of a repeated header, and no cookie.
func TestReplayHeaders(t *testing.T) {
	calls := 0
	app := newApp(t, nil, func(c fiber.Ctx) error {
		calls++
		c.Response().Header.Add("X-Multi", "a")
		c.Response().Header.Add("X-Multi", "b")
		c.Cookie(&fiber.Cookie{Name: "sid", Value: "secret"})
		return c.Status(fiber.StatusCreated).SendString("made")
	})
	want := []string{"a", "b"}

	first, body := post(t, app, "k1", `{}`)
	if first.StatusCode != fiber.StatusCreated || body != "made" || !reflect.DeepEqual(first.Header.Values("X-Multi"), want) ||
		first.Header.Get("Set-Cookie") == "" {
		t.Fatalf("first: %d %q %v", first.StatusCode, body, first.Header)
	}
	retry, body := post(t, app, "k1", `{}`)
	if retry.StatusCode != fiber.StatusCreated || body != "made" || !reflect.DeepEqual(retry.Header.Values("X-Multi"), want) {
		t.Fatalf("retry: %d %q %v", retry.StatusCode, body, retry.Header)
	}
	if c := retry.Header.Get("Set-Cookie"); c != "" {
		t.Errorf("retry replayed the cookie %q", c)
	}
	if calls != 1 {
		t.Errorf("handler ran %d times, want 1", calls)
	}
}

// A handler's error reaches Fiber's error handler unchanged and stores
// nothing, so a retry runs the handler again.
func TestHandlerErrorPassesThrough(t *testing.T) {
	calls := 0
	app := newApp(t, func(c fiber.Ctx, err error) error {
		t.Errorf("OnError called for a handler error: %v", err)
		return err
	}, func(c fiber.Ctx) error {
		calls++
		c.Set("X-Partial", "1")
		return fiber.NewError(fiber.StatusUnprocessableEntity, "bad amount")
	})
	for i := 1; i <= 2; i++ {
		resp, body := post(t, app, "k1", `{}`)
		if resp.StatusCode != fiber.StatusUnprocessableEntity || body != "bad amount" || calls != i {
			t.Fatalf("request %d: %d %q, handler ran %d times", i, resp.StatusCode, body, calls)
		}
	}
}

// OnError answers for every error of the middleware, not only the early ones.
func TestOnErrorGetsConflict(t *testing.T) {
	var got error
	app := newApp(t, func(c fiber.Ctx, err error) error {
		got = err
		return c.Status(fiber.StatusTeapot).SendString("custom")
	}, func(c fiber.Ctx) error { return c.SendString("ok") })

	if resp, _ := post(t, app, "k1", `{"a":1}`); resp.StatusCode != fiber.StatusOK || got != nil {
		t.Fatalf("first: %d, OnError got %v", resp.StatusCode, got)
	}
	resp, body := post(t, app, "k1", `{"a":2}`)
	if resp.StatusCode != fiber.StatusTeapot || body != "custom" || !errors.Is(got, pgidem.ErrConflict) {
		t.Fatalf("conflict: %d %q, OnError got %v", resp.StatusCode, body, got)
	}
}

// Without OnError, a client error says what is wrong and a server error
// does not quote the database.
func TestDefaultErrorBodies(t *testing.T) {
	app := newApp(t, nil, func(c fiber.Ctx) error { return c.SendString("ok") })
	resp, body := post(t, app, "bad key", `{}`)
	if resp.StatusCode != fiber.StatusBadRequest || !strings.Contains(body, "invalid idempotency key") {
		t.Fatalf("invalid key: %d %q", resp.StatusCode, body)
	}

	failing := fiber.New()
	failing.Post("/items", fiberv3idem.Middleware(fiberv3idem.Config{
		Store: mustStore(t),
		BeginTx: func(context.Context) (fiberv3idem.Tx, error) {
			return nil, errors.New("dial tcp 10.0.0.5:5432: refused")
		},
		Subject: func(fiber.Ctx) (string, error) { return "user-1", nil },
	}), func(c fiber.Ctx) error { return c.SendString("ok") })
	resp, body = post(t, failing, "k1", `{}`)
	if resp.StatusCode != fiber.StatusInternalServerError || body != "Internal Server Error" {
		t.Fatalf("BeginTx error: %d %q", resp.StatusCode, body)
	}
}

func mustStore(t *testing.T) *pgidem.Store {
	t.Helper()
	s, err := pgidem.New(pgidem.Config{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestMiddlewareRequiresConfig(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("Middleware did not panic without Store, BeginTx and Subject")
		}
	}()
	fiberv3idem.Middleware(fiberv3idem.Config{})
}
