package fiberv3idem_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/fiberv3idem"
	"github.com/gofiber/fiber/v3"
)

type mockRow struct {
	fp      []byte
	status  *int
	body    []byte
	headers []byte
	exp     time.Time
}

type mockDB struct {
	rows map[string]*mockRow
}

func newMockDB() *mockDB {
	return &mockDB{rows: make(map[string]*mockRow)}
}

func (m *mockDB) Exec(_ context.Context, sql string, args ...any) (int64, error) {
	if len(args) >= 5 {
		// Save: subjectHash, keyHash, status(int32), body([]byte), headers([]byte), ...
		k := fmt.Sprintf("%x:%x", args[0], args[1])
		if r, ok := m.rows[k]; ok {
			st := int(args[2].(int32))
			r.status = &st
			if b, ok := args[3].([]byte); ok {
				r.body = append([]byte(nil), b...)
			}
			if h, ok := args[4].([]byte); ok {
				r.headers = append([]byte(nil), h...)
			}
			return 1, nil
		}
	}
	return 0, nil
}

func (m *mockDB) QueryRow(_ context.Context, query string, args ...any) pgidem.Row {
	k := fmt.Sprintf("%x:%x", args[0], args[1])
	if len(args) >= 4 {
		// Claim: INSERT ... RETURNING (status, body, headers, ...)
		if _, exists := m.rows[k]; exists {
			return mockPGXRow{err: pgidem.ErrNoRows}
		}
		m.rows[k] = &mockRow{fp: append([]byte(nil), args[2].([]byte)...), exp: time.Now().Add(time.Minute)}
		return mockPGXRow{row: m.rows[k]}
	}
	r, ok := m.rows[k]
	if !ok {
		return mockPGXRow{err: pgidem.ErrNoRows}
	}
	return mockPGXRow{row: r}
}

type mockPGXRow struct {
	row *mockRow
	err error
}

func (r mockPGXRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) == 1 {
		// Claim: RETURNING status (nil) or similar
		return nil
	}
	if p, ok := dest[0].(*[]byte); ok {
		*p = append([]byte(nil), r.row.fp...)
	}
	if r.row.status != nil {
		switch p := dest[1].(type) {
		case **int:
			*p = r.row.status
		case **int32:
			v := int32(*r.row.status)
			*p = &v
		case *int32:
			*p = int32(*r.row.status)
		}
	}
	if len(dest) > 2 {
		if p, ok := dest[2].(*[]byte); ok {
			*p = r.row.body
		}
	}
	if len(dest) > 3 {
		if p, ok := dest[3].(*[]byte); ok {
			*p = r.row.headers
		}
	}
	if len(dest) > 4 {
		if p, ok := dest[4].(*time.Time); ok {
			*p = r.row.exp
		}
	}
	return nil
}

type mockTx struct {
	*mockDB
}

func (t *mockTx) Commit(context.Context) error   { return nil }
func (t *mockTx) Rollback(context.Context) error { return nil }

func TestFiberV3Middleware_ReplayAndConflict(t *testing.T) {
	db := newMockDB()
	store, err := pgidem.New(pgidem.Config{
		Secret: []byte("0123456789abcdef0123456789abcdef"),
		TTL:    time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int32
	app := fiber.New()
	app.Post("/orders", fiberv3idem.Middleware(fiberv3idem.Config{
		Store: store,
		BeginTx: func(context.Context) (fiberv3idem.Tx, error) {
			return &mockTx{db}, nil
		},
		Subject: func(c fiber.Ctx) (string, error) { return "u1", nil },
	}), func(c fiber.Ctx) error {
		n := calls.Add(1)
		c.Set("X-Custom", "v1")
		return c.Status(fiber.StatusCreated).JSON(fiber.Map{"call": n})
	})

	doReq := func(key, body string) (int, string, string) {
		req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewBufferString(body))
		req.Header.Set("Idempotency-Key", key)
		req.Header.Set("Content-Type", "application/json")
		resp, err := app.Test(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b), resp.Header.Get("X-Custom")
	}

	code, body, hdr := doReq("k1", `{"a":1}`)
	if code != fiber.StatusCreated || hdr != "v1" {
		t.Fatalf("first: got (%d, %s, %q)", code, body, hdr)
	}
	var m map[string]int
	_ = json.Unmarshal([]byte(body), &m)
	if m["call"] != 1 {
		t.Fatalf("expected call=1, got %v", m)
	}

	code, body, _ = doReq("k1", `{"a":1}`)
	if code != fiber.StatusCreated || calls.Load() != 1 {
		t.Fatalf("replay: got (%d, %s), calls=%d", code, body, calls.Load())
	}

	code, _, _ = doReq("k1", `{"a":2}`)
	if code != fiber.StatusConflict {
		t.Fatalf("conflict: got %d, want 409", code)
	}
}
