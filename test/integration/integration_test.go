// Package integration runs pgidem against a real PostgreSQL server.
// See internal/pgtest for how to point the tests at a database.
package integration

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/internal/pgtest"
	"github.com/Gliese436/pgidem/pgxidem"
	"github.com/Gliese436/pgidem/sqlidem"
	_ "github.com/jackc/pgx/v5/stdlib"
)

var errBoom = errors.New("boom")

func newStore(t *testing.T, db *pgtest.DB, ttl time.Duration) *pgidem.Store {
	t.Helper()
	s, err := pgidem.New(pgidem.Config{Table: db.Table, TTL: ttl, Secret: []byte("integration-secret")})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// request runs one idempotent request in its own transaction, the way an
// HTTP handler would: commit on success, roll back on any error.
// If hold is non-nil, the operation calls it before returning.
func request(ctx context.Context, db *pgtest.DB, s *pgidem.Store, key pgidem.Key, resp pgidem.Response, opErr error, hold func()) (pgidem.Result, error) {
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		return pgidem.Result{}, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit
	res, err := s.Do(ctx, pgxidem.Wrap(tx), key, func(context.Context) (pgidem.Response, error) {
		if hold != nil {
			hold()
		}
		return resp, opErr
	})
	if err != nil {
		return res, err
	}
	return res, tx.Commit(ctx)
}

func ok(status int, body string) pgidem.Response {
	return pgidem.Response{Status: status, Body: []byte(body)}
}

func TestReplayAfterCommit(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	s := newStore(t, db, time.Hour)
	key := pgidem.Key{Subject: "user-1", Value: "key-1", Scope: "orders.create", Request: []byte(`{"amount":100}`)}

	first, err := request(ctx, db, s, key, ok(201, `{"id":1}`), nil, nil)
	if err != nil || first.Replayed {
		t.Fatalf("first: %+v %v", first, err)
	}
	second, err := request(ctx, db, s, key, ok(500, "must not run"), nil, nil)
	if err != nil || !second.Replayed || second.Status != 201 || string(second.Body) != `{"id":1}` {
		t.Fatalf("second: %+v %v", second, err)
	}
}

// Scenario 11: two requests with the same key at the same time.
func TestConcurrentDuplicateWaitsAndReplays(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	s := newStore(t, db, time.Hour)
	key := pgidem.Key{Subject: "user-1", Value: "key-1"}

	entered, gate := make(chan struct{}), make(chan struct{})
	hold := func() { close(entered); <-gate }
	first := make(chan error, 1)
	go func() {
		_, err := request(ctx, db, s, key, ok(201, "first"), nil, hold)
		first <- err
	}()
	<-entered // the first request now holds the key's row lock

	second := make(chan pgidem.Result, 1)
	secondErr := make(chan error, 1)
	go func() {
		res, err := request(ctx, db, s, key, ok(500, "second"), nil, nil)
		second <- res
		secondErr <- err
	}()

	db.WaitForLock(t) // the second request is queued behind the first
	close(gate)
	if err := <-first; err != nil {
		t.Fatalf("first: %v", err)
	}
	res, err := <-second, <-secondErr
	if err != nil || !res.Replayed || res.Status != 201 || string(res.Body) != "first" {
		t.Fatalf("second: %+v %v", res, err)
	}
}

// Scenario 11 + 14: the first request fails while the second one waits.
func TestConcurrentDuplicateRunsAfterRollback(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	s := newStore(t, db, time.Hour)
	key := pgidem.Key{Subject: "user-1", Value: "key-1"}

	entered, gate := make(chan struct{}), make(chan struct{})
	hold := func() { close(entered); <-gate }
	first := make(chan error, 1)
	go func() {
		_, err := request(ctx, db, s, key, pgidem.Response{}, errBoom, hold)
		first <- err
	}()
	<-entered

	second := make(chan pgidem.Result, 1)
	secondErr := make(chan error, 1)
	go func() {
		res, err := request(ctx, db, s, key, ok(201, "second"), nil, nil)
		second <- res
		secondErr <- err
	}()

	db.WaitForLock(t)
	close(gate)
	if err := <-first; !errors.Is(err, errBoom) {
		t.Fatalf("first: %v, want errBoom", err)
	}
	res, err := <-second, <-secondErr
	if err != nil || res.Replayed || string(res.Body) != "second" {
		t.Fatalf("second: %+v %v", res, err)
	}
}

// Scenario 12: same key, different request.
func TestConflict(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	s := newStore(t, db, time.Hour)
	key := pgidem.Key{Subject: "user-1", Value: "key-1", Scope: "orders.create", Request: []byte(`{"amount":100}`)}
	if _, err := request(ctx, db, s, key, ok(201, ""), nil, nil); err != nil {
		t.Fatal(err)
	}

	other := key
	other.Request = []byte(`{"amount":999}`)
	if _, err := request(ctx, db, s, other, ok(201, ""), nil, nil); !errors.Is(err, pgidem.ErrConflict) {
		t.Fatalf("different request: %v, want ErrConflict", err)
	}
	other = key
	other.Scope = "coupons.redeem"
	if _, err := request(ctx, db, s, other, ok(201, ""), nil, nil); !errors.Is(err, pgidem.ErrConflict) {
		t.Fatalf("different scope: %v, want ErrConflict", err)
	}
}

// Scenario 13: different subjects using the same key value.
func TestSubjectsAreIsolated(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	s := newStore(t, db, time.Hour)
	a := pgidem.Key{Subject: "user-a", Value: "shared"}
	b := pgidem.Key{Subject: "user-b", Value: "shared"}

	if _, err := request(ctx, db, s, a, ok(201, "a"), nil, nil); err != nil {
		t.Fatal(err)
	}
	res, err := request(ctx, db, s, b, ok(201, "b"), nil, nil)
	if err != nil || res.Replayed || string(res.Body) != "b" {
		t.Fatalf("user-b saw another subject's response: %+v %v", res, err)
	}
}

// Scenario 14: a failed request leaves nothing behind.
func TestFailureIsNotRecorded(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	s := newStore(t, db, time.Hour)
	key := pgidem.Key{Subject: "user-1", Value: "key-1"}

	if _, err := request(ctx, db, s, key, pgidem.Response{}, errBoom, nil); !errors.Is(err, errBoom) {
		t.Fatalf("first: %v, want errBoom", err)
	}
	res, err := request(ctx, db, s, key, ok(201, "retry"), nil, nil)
	if err != nil || res.Replayed || string(res.Body) != "retry" {
		t.Fatalf("retry: %+v %v", res, err)
	}
}

// Scenario 15: expired keys are treated as new and removed by Cleanup.
func TestExpiryAndCleanup(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	const ttl = 200 * time.Millisecond
	s := newStore(t, db, ttl)
	old := pgidem.Key{Subject: "user-1", Value: "old", Request: []byte("a")}
	if _, err := request(ctx, db, s, old, ok(201, "old"), nil, nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(ttl + 100*time.Millisecond)

	// A new request may reuse an expired key, even with a different body.
	reused := old
	reused.Request = []byte("b")
	res, err := request(ctx, db, s, reused, ok(201, "new"), nil, nil)
	if err != nil || res.Replayed {
		t.Fatalf("expired key: %+v %v", res, err)
	}

	stale := pgidem.Key{Subject: "user-1", Value: "stale"}
	if _, err := request(ctx, db, s, stale, ok(201, ""), nil, nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(ttl + 100*time.Millisecond)
	fresh := pgidem.Key{Subject: "user-1", Value: "fresh"}
	if _, err := request(ctx, db, s, fresh, ok(201, ""), nil, nil); err != nil {
		t.Fatal(err)
	}

	n, err := s.Cleanup(ctx, pgxidem.Wrap(db.Pool), 100)
	if err != nil || n != 2 {
		t.Fatalf("cleanup removed %d rows (%v), want 2", n, err)
	}
	var left int
	if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM "+db.Table).Scan(&left); err != nil || left != 1 {
		t.Fatalf("rows left: %d (%v), want 1", left, err)
	}
}

func TestEmptyBodyReplays(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	s := newStore(t, db, time.Hour)
	key := pgidem.Key{Subject: "user-1", Value: "key-1"}
	if _, err := request(ctx, db, s, key, pgidem.Response{Status: 204}, nil, nil); err != nil {
		t.Fatal(err)
	}
	res, err := request(ctx, db, s, key, ok(500, "must not run"), nil, nil)
	if err != nil || !res.Replayed || res.Status != 204 || len(res.Body) != 0 {
		t.Fatalf("replay: %+v %v", res, err)
	}
}

func TestDatabaseSQLAdapter(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	s := newStore(t, db, time.Hour)
	sqlDB, err := sql.Open("pgx", db.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sqlDB.Close() })

	run := func(body string) pgidem.Result {
		t.Helper()
		tx, err := sqlDB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback() //nolint:errcheck // no-op after commit
		res, err := s.Do(ctx, sqlidem.Wrap(tx), pgidem.Key{Subject: "user-1", Value: "key-1"},
			func(context.Context) (pgidem.Response, error) { return ok(201, body), nil })
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		return res
	}
	if res := run("first"); res.Replayed {
		t.Fatalf("first: %+v", res)
	}
	if res := run("second"); !res.Replayed || string(res.Body) != "first" {
		t.Fatalf("second: %+v", res)
	}
}
