package fiberidem

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Gliese436/pgidem"
	"github.com/gofiber/fiber/v2"
)

type mockRow struct {
	scan func(dest ...any) error
}

func (r mockRow) Scan(dest ...any) error {
	return r.scan(dest...)
}

type mockTx struct {
	committed  bool
	rolledBack bool
	completed  bool
	status     int
	body       []byte
	hash       []byte
}

func (t *mockTx) Exec(_ context.Context, query string, args ...any) (int64, error) {
	if strings.Contains(query, "SET status") && len(args) >= 4 {
		switch s := args[2].(type) {
		case int:
			t.status = s
		case int32:
			t.status = int(s)
		}
		if b, ok := args[3].([]byte); ok {
			t.body = append([]byte(nil), b...)
		}
		t.completed = true
	}
	return 1, nil
}

func (t *mockTx) QueryRow(_ context.Context, query string, args ...any) pgidem.Row {
	return mockRow{scan: func(dest ...any) error {
		if strings.Contains(query, "INSERT INTO") && len(args) >= 3 && t.hash == nil {
			if h, ok := args[2].([]byte); ok {
				t.hash = append([]byte(nil), h...)
			}
		}
		*(dest[0].(*[]byte)) = append([]byte(nil), t.hash...)
		if t.completed {
			s := int32(t.status)
			*(dest[1].(**int32)) = &s
			b := append([]byte(nil), t.body...)
			*(dest[2].(*[]byte)) = b
		} else {
			*(dest[1].(**int32)) = nil
			*(dest[2].(*[]byte)) = nil
		}
		if len(dest) > 3 {
			*(dest[3].(*[]byte)) = nil
		}
		return nil
	}}
}

func (t *mockTx) Commit(_ context.Context) error   { t.committed = true; return nil }
func (t *mockTx) Rollback(_ context.Context) error { t.rolledBack = true; return nil }

func newTestStore(t *testing.T) *pgidem.Store {
	t.Helper()
	s, err := pgidem.New(pgidem.Config{
		TTL:    time.Minute,
		Secret: []byte("test-secret-0123456789abcdef0123"),
	})
	if err != nil {
		t.Fatalf("pgidem.New: %v", err)
	}
	return s
}

func TestMiddleware_ExecuteReplayAndConflict(t *testing.T) {
	s := newTestStore(t)
	tx := &mockTx{}
	calls := 0

	app := fiber.New()
	app.Use(Middleware(Config{
		Store:   s,
		BeginTx: func(context.Context) (Tx, error) { return tx, nil },
		Subject: func(c *fiber.Ctx) (string, error) {
			if c.Get("X-Auth") == "fail" {
				return "", errors.New("unauthorized")
			}
			return "user-1", nil
		},
	}))
	app.Post("/v1/items", func(c *fiber.Ctx) error {
		calls++
		return c.Status(fiber.StatusCreated).SendString(`{"id":1}`)
	})

	// 1. Pass-through without Idempotency-Key.
	req0 := httptest.NewRequest(http.MethodPost, "/v1/items", strings.NewReader(`{}`))
	resp0, err := app.Test(req0)
	if err != nil || resp0.StatusCode != fiber.StatusCreated || calls != 1 {
		t.Fatalf("pass-through failed: err=%v status=%d calls=%d", err, resp0.StatusCode, calls)
	}

	// 2. Unauthorized subject.
	reqUnauth := httptest.NewRequest(http.MethodPost, "/v1/items", nil)
	reqUnauth.Header.Set(DefaultHeader, "k1")
	reqUnauth.Header.Set("X-Auth", "fail")
	respUnauth, err := app.Test(reqUnauth)
	if err != nil || respUnauth.StatusCode != fiber.StatusUnauthorized {
		t.Fatalf("expected 401, got err=%v status=%d", err, respUnauth.StatusCode)
	}

	// 3. First idempotent request.
	req1 := httptest.NewRequest(http.MethodPost, "/v1/items", strings.NewReader(`{"a":1}`))
	req1.Header.Set(DefaultHeader, "k1")
	resp1, err := app.Test(req1)
	if err != nil || resp1.StatusCode != fiber.StatusCreated || calls != 2 || !tx.committed {
		t.Fatalf("first idempotent call failed: err=%v status=%d calls=%d committed=%v", err, resp1.StatusCode, calls, tx.committed)
	}

	// 4. Replay with same key and body.
	req2 := httptest.NewRequest(http.MethodPost, "/v1/items", strings.NewReader(`{"a":1}`))
	req2.Header.Set(DefaultHeader, "k1")
	resp2, err := app.Test(req2)
	if err != nil || resp2.StatusCode != fiber.StatusCreated || calls != 2 {
		t.Fatalf("replay failed: err=%v status=%d calls=%d", err, resp2.StatusCode, calls)
	}
	b, _ := io.ReadAll(resp2.Body)
	if string(b) != `{"id":1}` {
		t.Fatalf("unexpected replay body: %q", string(b))
	}

	// 5. Conflict with different body.
	req3 := httptest.NewRequest(http.MethodPost, "/v1/items", strings.NewReader(`{"a":2}`))
	req3.Header.Set(DefaultHeader, "k1")
	resp3, err := app.Test(req3)
	if err != nil || resp3.StatusCode != fiber.StatusConflict {
		t.Fatalf("expected 409, got err=%v status=%d", err, resp3.StatusCode)
	}
}
