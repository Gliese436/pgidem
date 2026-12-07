package integration_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/httpidem"
	"github.com/Gliese436/pgidem/internal/pgtest"
	"github.com/Gliese436/pgidem/pgxidem"
	"github.com/jackc/pgx/v5"
)

type e2eTx struct {
	pgidem.DB
	tx pgx.Tx
}

func (t e2eTx) Commit(ctx context.Context) error   { return t.tx.Commit(ctx) }
func (t e2eTx) Rollback(ctx context.Context) error { return t.tx.Rollback(ctx) }

func TestHTTPIdemE2E(t *testing.T) {
	db := pgtest.New(t)
	ctx := context.Background()

	store, err := pgidem.New(pgidem.Config{
		Table:            db.Table,
		Secret:           []byte("0123456789abcdef0123456789abcdef"),
		TTL:              time.Minute,
		MaxResponseBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int32
	mw := httpidem.Middleware(httpidem.Config{
		Store: store,
		BeginTx: func(ctx context.Context) (httpidem.Tx, error) {
			tx, err := db.Pool.Begin(ctx)
			if err != nil {
				return nil, err
			}
			return e2eTx{pgxidem.Wrap(tx), tx}, nil
		},
		Subject: func(r *http.Request) (string, error) { return "e2e-user", nil },
	})

	srv := httptest.NewServer(mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"call":` + string(rune('0'+n)) + `}`))
	})))
	defer srv.Close()

	doReq := func(key, body string) (int, string) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/payments", bytes.NewBufferString(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Idempotency-Key", key)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	// 1. First request
	code, body := doReq("e2e-key-1", `{"amount":100}`)
	if code != http.StatusCreated || body != `{"call":1}` {
		t.Fatalf("first: got (%d, %q), want (201, {\"call\":1})", code, body)
	}

	// 2. Retry with same key & body -> replayed
	code, body = doReq("e2e-key-1", `{"amount":100}`)
	if code != http.StatusCreated || body != `{"call":1}` {
		t.Fatalf("retry: got (%d, %q), want (201, {\"call\":1})", code, body)
	}
	if calls.Load() != 1 {
		t.Fatalf("handler called %d times, want 1", calls.Load())
	}

	// 3. Same key with different body -> 409 Conflict
	code, _ = doReq("e2e-key-1", `{"amount":200}`)
	if code != http.StatusConflict {
		t.Fatalf("conflict: got %d, want 409", code)
	}
}

// The first answer carries every header the handler set. A retry gets the
// stored ones: every value of a repeated header, and no cookie.
func TestHTTPIdemHeaders(t *testing.T) {
	db := pgtest.New(t)
	store, err := pgidem.New(pgidem.Config{Table: db.Table, Secret: []byte("0123456789abcdef0123456789abcdef")})
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	mw := httpidem.Middleware(httpidem.Config{
		Store: store,
		BeginTx: func(ctx context.Context) (httpidem.Tx, error) {
			tx, err := db.Pool.Begin(ctx)
			if err != nil {
				return nil, err
			}
			return e2eTx{pgxidem.Wrap(tx), tx}, nil
		},
		Subject: func(*http.Request) (string, error) { return "e2e-user", nil },
	})
	srv := httptest.NewServer(mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Add("Link", "</a>; rel=prev")
		w.Header().Add("Link", "</b>; rel=next")
		http.SetCookie(w, &http.Cookie{Name: "sid", Value: "secret"})
		w.WriteHeader(http.StatusCreated)
		w.WriteHeader(http.StatusTeapot) // ignored, as by net/http
		_, _ = w.Write([]byte("made"))
	})))
	defer srv.Close()

	want := []string{"</a>; rel=prev", "</b>; rel=next"}
	for i, wantCookie := range []bool{true, false} {
		req, err := http.NewRequest(http.MethodPost, srv.URL+"/items", bytes.NewBufferString(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Idempotency-Key", "headers-1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusCreated || string(body) != "made" || !reflect.DeepEqual(resp.Header.Values("Link"), want) {
			t.Fatalf("request %d: %d %q %v", i, resp.StatusCode, body, resp.Header)
		}
		if got := resp.Header.Get("Set-Cookie") != ""; got != wantCookie {
			t.Errorf("request %d: cookie sent = %v, want %v", i, got, wantCookie)
		}
	}
	if calls.Load() != 1 {
		t.Errorf("handler ran %d times, want 1", calls.Load())
	}
}

// The handler writes through the request's transaction. An answer with a
// 5xx status rolls it back and stores nothing, so a retry runs it again.
func TestHTTPIdemServerErrorRollsBack(t *testing.T) {
	db := pgtest.New(t)
	ctx := context.Background()
	store, err := pgidem.New(pgidem.Config{Table: db.Table, Secret: []byte("0123456789abcdef0123456789abcdef")})
	if err != nil {
		t.Fatal(err)
	}
	side := db.Table + "_side"
	if _, err := db.Pool.Exec(ctx, "CREATE TABLE "+side+" (n int)"); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	mw := httpidem.Middleware(httpidem.Config{
		Store: store,
		BeginTx: func(ctx context.Context) (httpidem.Tx, error) {
			tx, err := db.Pool.Begin(ctx)
			if err != nil {
				return nil, err
			}
			return e2eTx{pgxidem.Wrap(tx), tx}, nil
		},
		Subject: func(*http.Request) (string, error) { return "e2e-user", nil },
	})
	srv := httptest.NewServer(mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		tx, ok := httpidem.TxFromContext(r.Context())
		if !ok {
			t.Error("no transaction in the handler's context")
			return
		}
		if _, err := tx.Exec(r.Context(), "INSERT INTO "+side+" VALUES ($1)", n); err != nil {
			t.Error(err)
		}
		if n == 1 {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "try again", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("made"))
	})))
	defer srv.Close()

	for i, want := range []struct {
		status      int
		body        string
		calls, rows int
	}{
		{http.StatusServiceUnavailable, "try again\n", 1, 0}, // sent, but rolled back
		{http.StatusCreated, "made", 2, 1},                   // runs again
		{http.StatusCreated, "made", 2, 1},                   // replays
	} {
		req, err := http.NewRequest(http.MethodPost, srv.URL+"/items", bytes.NewBufferString(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Idempotency-Key", "failing-1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		var rows int
		if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM "+side).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != want.status || string(body) != want.body || int(calls.Load()) != want.calls || rows != want.rows {
			t.Fatalf("request %d: %d %q, handler ran %d times, %d rows; want %+v", i+1, resp.StatusCode, body, calls.Load(), rows, want)
		}
		if i == 0 && resp.Header.Get("Retry-After") != "1" {
			t.Errorf("the failed answer lost its headers: %v", resp.Header)
		}
	}
}
