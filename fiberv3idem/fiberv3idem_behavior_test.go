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
// on a table of its own, and the pool it uses. The test is skipped without a
// database.
func newApp(t *testing.T, onError func(fiber.Ctx, error) error, handler fiber.Handler) (*fiber.App, *pgxpool.Pool) {
	t.Helper()
	return newAppWith(t, func(c *fiberv3idem.Config) { c.OnError = onError }, handler)
}

// newAppWith is newApp with the middleware's Config changed by configure.
func newAppWith(t *testing.T, configure func(*fiberv3idem.Config), handler fiber.Handler) (*fiber.App, *pgxpool.Pool) {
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
	cfg := fiberv3idem.Config{
		Store: store,
		BeginTx: func(ctx context.Context) (fiberv3idem.Tx, error) {
			tx, err := pool.Begin(ctx)
			if err != nil {
				return nil, err
			}
			return e2eTx{pgxidem.Wrap(tx), tx}, nil
		},
		Subject: func(fiber.Ctx) (string, error) { return "user-1", nil },
	}
	configure(&cfg)
	app.Post("/items", fiberv3idem.Middleware(cfg), handler)
	return app, pool
}

// post sends body to /items under key (none if empty) and returns the response and its body.
func post(t *testing.T, app *fiber.App, key, body string) (*http.Response, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/items", strings.NewReader(body))
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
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
	app, _ := newApp(t, nil, func(c fiber.Ctx) error {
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
	app, _ := newApp(t, func(c fiber.Ctx, err error) error {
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

// The handlers write through the request's transaction. An answer with a
// 5xx status rolls it back and stores nothing, so a retry runs them again.
func TestServerErrorRollsBack(t *testing.T) {
	side := fmt.Sprintf("pgidem_fiberv3_side_%d", time.Now().UnixNano())
	calls := 0
	app, pool := newApp(t, nil, func(c fiber.Ctx) error {
		calls++
		ctx := c.Context()
		tx, ok := fiberv3idem.TxFromContext(ctx)
		if !ok {
			return errors.New("no transaction in the handler's context")
		}
		if _, err := tx.Exec(ctx, "INSERT INTO "+side+" VALUES ($1)", calls); err != nil {
			return err
		}
		if calls == 1 {
			return c.Status(fiber.StatusServiceUnavailable).SendString("try again")
		}
		return c.Status(fiber.StatusCreated).SendString("made")
	})
	ctx := context.Background()
	if _, err := pool.Exec(ctx, "CREATE TABLE "+side+" (n int)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+side) })

	for i, want := range []struct {
		status      int
		body        string
		calls, rows int
	}{
		{fiber.StatusServiceUnavailable, "try again", 1, 0}, // sent, but rolled back
		{fiber.StatusCreated, "made", 2, 1},                 // runs again
		{fiber.StatusCreated, "made", 2, 1},                 // replays
	} {
		resp, body := post(t, app, "k1", `{}`)
		var rows int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM "+side).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != want.status || body != want.body || calls != want.calls || rows != want.rows {
			t.Fatalf("request %d: %d %q, handler ran %d times, %d rows; want %+v", i+1, resp.StatusCode, body, calls, rows, want)
		}
	}
}

// OnError answers for every error of the middleware, not only the early ones.
func TestOnErrorGetsConflict(t *testing.T) {
	var got error
	app, _ := newApp(t, func(c fiber.Ctx, err error) error {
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
	app, _ := newApp(t, nil, func(c fiber.Ctx) error { return c.SendString("ok") })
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

// With Required, a request without a key is rejected with 400 before the
// handlers run, through OnError if set.
func TestRequiredKey(t *testing.T) {
	for _, custom := range []bool{false, true} {
		var got error
		app, _ := newAppWith(t, func(c *fiberv3idem.Config) {
			c.Required = true
			if custom {
				c.OnError = func(c fiber.Ctx, err error) error {
					got = err
					return c.SendStatus(fiber.StatusTeapot)
				}
			}
		}, func(c fiber.Ctx) error {
			t.Error("handler ran")
			return nil
		})
		resp, body := post(t, app, "", `{}`)
		want := fiber.StatusBadRequest
		if custom {
			want = fiber.StatusTeapot
		}
		if resp.StatusCode != want || custom != errors.Is(got, pgidem.ErrInvalidKey) {
			t.Errorf("OnError set = %v: %d %q, OnError got %v", custom, resp.StatusCode, body, got)
		}
	}
}

// A status that Keep rejects is sent, but its writes roll back and a retry
// runs the handlers again. A kept status replays.
func TestKeepRejectsStatus(t *testing.T) {
	side := fmt.Sprintf("pgidem_fiberv3idem_keep_%d", time.Now().UnixNano())
	calls := 0
	app, pool := newAppWith(t, func(c *fiberv3idem.Config) {
		c.Keep = func(status int) bool { return status < 400 }
	}, func(c fiber.Ctx) error {
		calls++
		ctx := c.Context()
		tx, ok := fiberv3idem.TxFromContext(ctx)
		if !ok {
			return errors.New("no transaction in the handler's context")
		}
		if _, err := tx.Exec(ctx, "INSERT INTO "+side+" VALUES ($1)", calls); err != nil {
			return err
		}
		if calls == 1 {
			return c.Status(fiber.StatusForbidden).SendString("not yet")
		}
		return c.Status(fiber.StatusCreated).SendString("made")
	})
	ctx := context.Background()
	if _, err := pool.Exec(ctx, "CREATE TABLE "+side+" (n int)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+side) })

	for i, want := range []struct {
		status      int
		body        string
		calls, rows int
	}{
		{fiber.StatusForbidden, "not yet", 1, 0}, // sent, but rolled back
		{fiber.StatusCreated, "made", 2, 1},      // runs again
		{fiber.StatusCreated, "made", 2, 1},      // replays
	} {
		resp, body := post(t, app, "k1", `{}`)
		var rows int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM "+side).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != want.status || body != want.body || calls != want.calls || rows != want.rows {
			t.Fatalf("request %d: %d %q, handler ran %d times, %d rows; want %+v", i+1, resp.StatusCode, body, calls, rows, want)
		}
	}
}
