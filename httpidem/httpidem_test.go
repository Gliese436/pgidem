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

// OnError answers for every error of the middleware, not only the early ones.
func TestMiddleware_OnErrorGetsConflict(t *testing.T) {
	var got error
	h := Middleware(Config{
		Store: newTestStore(t),
		BeginTx: func() func(context.Context) (Tx, error) {
			tx := &mockTx{}
			return func(context.Context) (Tx, error) { return tx, nil }
		}(),
		Subject: func(*http.Request) (string, error) { return "user-1", nil },
		OnError: func(w http.ResponseWriter, _ *http.Request, err error) {
			got = err
			w.WriteHeader(http.StatusTeapot)
		},
	})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))

	send := func(body string) int {
		req := httptest.NewRequest(http.MethodPost, "/v1/items", strings.NewReader(body))
		req.Header.Set(DefaultHeader, "key-1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	if code := send(`{"a":1}`); code != http.StatusOK || got != nil {
		t.Fatalf("first: %d, OnError got %v", code, got)
	}
	if code := send(`{"a":2}`); code != http.StatusTeapot || !errors.Is(got, pgidem.ErrConflict) {
		t.Fatalf("conflict: %d, OnError got %v", code, got)
	}
}

// Without OnError, a client error says what is wrong and a server error
// does not quote the database.
func TestMiddleware_DefaultErrorBodies(t *testing.T) {
	h := Middleware(Config{
		Store:   newTestStore(t),
		BeginTx: func(context.Context) (Tx, error) { return nil, errors.New("dial tcp 10.0.0.5:5432: refused") },
		Subject: func(*http.Request) (string, error) { return "user-1", nil },
	})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))

	for _, tc := range []struct {
		key, want string
		code      int
	}{
		{strings.Repeat("k", DefaultMaxKeyLength+1), "invalid idempotency key", http.StatusBadRequest},
		{"key-1", "Internal Server Error\n", http.StatusInternalServerError},
	} {
		req := httptest.NewRequest(http.MethodPost, "/v1/items", strings.NewReader(`{}`))
		req.Header.Set(DefaultHeader, tc.key)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != tc.code || !strings.Contains(rec.Body.String(), tc.want) || strings.Contains(rec.Body.String(), "10.0.0.5") {
			t.Errorf("key of %d bytes: %d %q, want %d containing %q", len(tc.key), rec.Code, rec.Body.String(), tc.code, tc.want)
		}
	}
}

func TestMiddleware_RequiresConfig(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("Middleware did not panic without Store, BeginTx and Subject")
		}
	}()
	Middleware(Config{})
}

// A body over MaxRequestBytes is answered with 413, through OnError if set.
func TestMiddleware_RequestTooLarge(t *testing.T) {
	for _, custom := range []bool{false, true} {
		var got error
		cfg := Config{
			Store:           newTestStore(t),
			BeginTx:         func(context.Context) (Tx, error) { t.Error("BeginTx called"); return nil, errors.New("unreachable") },
			Subject:         func(*http.Request) (string, error) { return "user-1", nil },
			MaxRequestBytes: 4,
		}
		want := http.StatusRequestEntityTooLarge
		if custom {
			want = http.StatusTeapot
			cfg.OnError = func(w http.ResponseWriter, _ *http.Request, err error) {
				got = err
				w.WriteHeader(http.StatusTeapot)
			}
		}
		h := Middleware(cfg)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("handler ran") }))
		req := httptest.NewRequest(http.MethodPost, "/v1/items", strings.NewReader("12345"))
		req.Header.Set(DefaultHeader, "key-1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != want || custom != errors.Is(got, ErrRequestTooLarge) {
			t.Errorf("OnError set = %v: status %d, OnError got %v", custom, rec.Code, got)
		}
	}
}

// With Required, a request without a key is rejected with 400 before the
// handler or a transaction, through OnError if set.
func TestMiddleware_RequiredKey(t *testing.T) {
	for _, custom := range []bool{false, true} {
		var got error
		cfg := Config{
			Store:    newTestStore(t),
			BeginTx:  func(context.Context) (Tx, error) { t.Error("BeginTx called"); return nil, errors.New("unreachable") },
			Subject:  func(*http.Request) (string, error) { return "user-1", nil },
			Required: true,
		}
		want := http.StatusBadRequest
		if custom {
			want = http.StatusTeapot
			cfg.OnError = func(w http.ResponseWriter, _ *http.Request, err error) {
				got = err
				w.WriteHeader(http.StatusTeapot)
			}
		}
		h := Middleware(cfg)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("handler ran") }))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/items", strings.NewReader(`{}`)))
		if rec.Code != want || custom != errors.Is(got, pgidem.ErrInvalidKey) {
			t.Errorf("OnError set = %v: status %d %q, OnError got %v", custom, rec.Code, rec.Body.String(), got)
		}
		if !custom && !strings.Contains(rec.Body.String(), DefaultHeader) {
			t.Errorf("body %q does not name the header", rec.Body.String())
		}
	}
}

// A status that Keep rejects is sent but not stored: the transaction rolls
// back and a retry runs the handler again. Kept statuses replay.
func TestMiddleware_Keep(t *testing.T) {
	tx := &mockTx{}
	status := http.StatusForbidden
	calls := 0
	h := Middleware(Config{
		Store:   newTestStore(t),
		BeginTx: func(context.Context) (Tx, error) { tx.committed, tx.rolledBack = false, false; return tx, nil },
		Subject: func(*http.Request) (string, error) { return "user-1", nil },
		Keep:    func(status int) bool { return status < 400 },
	})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(status)
		_, _ = w.Write([]byte(http.StatusText(status)))
	}))
	send := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/items", strings.NewReader(`{}`))
		req.Header.Set(DefaultHeader, "key-1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	if rec := send(); rec.Code != http.StatusForbidden || tx.committed || !tx.rolledBack || tx.completed {
		t.Fatalf("403: code %d, committed %v, stored %v", rec.Code, tx.committed, tx.completed)
	}
	status = http.StatusCreated
	if rec := send(); rec.Code != http.StatusCreated || !tx.committed || calls != 2 {
		t.Fatalf("retry: code %d, committed %v, handler ran %d times", rec.Code, tx.committed, calls)
	}
	status = http.StatusTeapot // not used: the retry replays
	if rec := send(); rec.Code != http.StatusCreated || calls != 2 {
		t.Fatalf("replay: code %d, handler ran %d times", rec.Code, calls)
	}
}
