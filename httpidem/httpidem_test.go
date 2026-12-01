package httpidem

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Gliese436/pgidem"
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
		// Scan(&r.stored, &r.status, &r.body)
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

func TestMiddleware_PassThroughWithoutHeader(t *testing.T) {
	s := newTestStore(t)
	called := 0
	h := Middleware(Config{
		Store: s,
		BeginTx: func(context.Context) (Tx, error) {
			t.Fatal("BeginTx should not be called without header")
			return nil, nil
		},
		Subject: func(*http.Request) (string, error) { return "u1", nil },
	})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called++
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))

	req := httptest.NewRequest(http.MethodPost, "/v1/pay", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if called != 1 || rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Fatalf("unexpected response: called=%d code=%d body=%q", called, rec.Code, rec.Body.String())
	}
}

func TestMiddleware_ExecuteAndReplay(t *testing.T) {
	s := newTestStore(t)
	tx := &mockTx{}
	calls := 0

	h := Middleware(Config{
		Store:   s,
		BeginTx: func(context.Context) (Tx, error) { return tx, nil },
		Subject: func(*http.Request) (string, error) { return "user-1", nil },
	})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":1}`))
	}))

	// First request executes handler.
	req1 := httptest.NewRequest(http.MethodPost, "/v1/items", strings.NewReader(`{"a":1}`))
	req1.Header.Set(DefaultHeader, "key-1")
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, req1)

	if calls != 1 || rec1.Code != http.StatusCreated || rec1.Body.String() != `{"id":1}` {
		t.Fatalf("first call failed: calls=%d code=%d body=%q", calls, rec1.Code, rec1.Body.String())
	}
	if !tx.committed {
		t.Fatal("expected tx to be committed")
	}

	// Second request with same key and body replays cached response.
	req2 := httptest.NewRequest(http.MethodPost, "/v1/items", strings.NewReader(`{"a":1}`))
	req2.Header.Set(DefaultHeader, "key-1")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)

	if calls != 1 || rec2.Code != http.StatusCreated || rec2.Body.String() != `{"id":1}` {
		t.Fatalf("replay failed: calls=%d code=%d body=%q", calls, rec2.Code, rec2.Body.String())
	}
}

func TestMiddleware_ConflictAndSubjectError(t *testing.T) {
	s := newTestStore(t)
	tx := &mockTx{}

	h := Middleware(Config{
		Store:   s,
		BeginTx: func(context.Context) (Tx, error) { return tx, nil },
		Subject: func(r *http.Request) (string, error) {
			if r.Header.Get("X-Auth") == "fail" {
				return "", errors.New("unauthorized")
			}
			return "user-1", nil
		},
	})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))

	// Unauthorized subject.
	reqUnauth := httptest.NewRequest(http.MethodPost, "/v1/items", nil)
	reqUnauth.Header.Set(DefaultHeader, "key-1")
	reqUnauth.Header.Set("X-Auth", "fail")
	recUnauth := httptest.NewRecorder()
	h.ServeHTTP(recUnauth, reqUnauth)
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", recUnauth.Code)
	}

	// First valid request.
	req1 := httptest.NewRequest(http.MethodPost, "/v1/items", strings.NewReader(`{"a":1}`))
	req1.Header.Set(DefaultHeader, "key-2")
	h.ServeHTTP(httptest.NewRecorder(), req1)

	// Different body with same key -> 409 Conflict.
	req2 := httptest.NewRequest(http.MethodPost, "/v1/items", strings.NewReader(`{"a":2}`))
	req2.Header.Set(DefaultHeader, "key-2")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d", rec2.Code)
	}
}
