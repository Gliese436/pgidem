package integration_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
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
