// Package integration runs pgidem against a real PostgreSQL server.
// See internal/pgtest for how to point the tests at a database.
package integration

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/internal/pgtest"
	"github.com/Gliese436/pgidem/pgxidem"
	"github.com/Gliese436/pgidem/sqlidem"
	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "github.com/lib/pq"
)

var errBoom = errors.New("boom")

// eachDB runs test against a regular table and against a Citus distributed
// table, as the subtests "postgres" and "citus". Each one is skipped when its
// database URL is not set (see internal/pgtest).
func eachDB(t *testing.T, test func(t *testing.T, db *pgtest.DB)) {
	t.Run("postgres", func(t *testing.T) { test(t, pgtest.New(t)) })
	t.Run("citus", func(t *testing.T) { test(t, pgtest.NewCitus(t)) })
}

// sqlDrivers are the database/sql drivers sqlidem is tested with:
// github.com/jackc/pgx/v5/stdlib and github.com/lib/pq.
var sqlDrivers = []string{"pgx", "postgres"}

// eachSQLDriver opens db through every driver in sqlDrivers and runs test with
// it, as a subtest named after the driver.
func eachSQLDriver(t *testing.T, db *pgtest.DB, test func(t *testing.T, sqlDB *sql.DB)) {
	for _, driver := range sqlDrivers {
		t.Run(driver, func(t *testing.T) {
			sqlDB, err := sql.Open(driver, db.URL)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { sqlDB.Close() })
			test(t, sqlDB)
		})
	}
}

func newStore(t *testing.T, db *pgtest.DB, ttl time.Duration) *pgidem.Store {
	t.Helper()
	s, err := pgidem.New(pgidem.Config{Table: db.Table, Distributed: db.Distributed, TTL: ttl, Secret: []byte("integration-secret")})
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

func TestReplayAfterCommit(t *testing.T) { eachDB(t, testReplayAfterCommit) }

func testReplayAfterCommit(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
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
	eachDB(t, testConcurrentDuplicateWaitsAndReplays)
}

func testConcurrentDuplicateWaitsAndReplays(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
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
	eachDB(t, testConcurrentDuplicateRunsAfterRollback)
}

func testConcurrentDuplicateRunsAfterRollback(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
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
func TestConflict(t *testing.T) { eachDB(t, testConflict) }

func testConflict(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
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
func TestSubjectsAreIsolated(t *testing.T) { eachDB(t, testSubjectsAreIsolated) }

func testSubjectsAreIsolated(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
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
func TestFailureIsNotRecorded(t *testing.T) { eachDB(t, testFailureIsNotRecorded) }

func testFailureIsNotRecorded(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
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

// #17: a caller that commits after Do failed keeps its own earlier work but
// stores neither the key nor the operation's partial writes, whether the
// operation returned an error or aborted the transaction.
func TestCommitAfterFailureStoresNothing(t *testing.T) {
	eachDB(t, testCommitAfterFailureStoresNothing)
}

func testCommitAfterFailureStoresNothing(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	side := db.Table + "_side"
	if _, err := db.Pool.Exec(ctx, "CREATE TABLE "+side+" (note text)"); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		fail func(ctx context.Context, tx pgx.Tx) error
	}{
		{"operation error", func(context.Context, pgx.Tx) error { return errBoom }},
		{"aborted transaction", func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, "SELECT 1/0")
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := pgidem.Key{Subject: "user-1", Value: strings.ReplaceAll(tc.name, " ", "-")}
			tx, err := db.Pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit
			if _, err := tx.Exec(ctx, "INSERT INTO "+side+" VALUES ('before')"); err != nil {
				t.Fatal(err)
			}
			_, err = s.Do(ctx, pgxidem.Wrap(tx), key, func(ctx context.Context) (pgidem.Response, error) {
				if _, err := tx.Exec(ctx, "INSERT INTO "+side+" VALUES ('partial')"); err != nil {
					return pgidem.Response{}, err
				}
				return pgidem.Response{}, tc.fail(ctx, tx)
			})
			if err == nil {
				t.Fatal("Do succeeded")
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("commit after Do failed: %v", err)
			}

			var notes []string
			rows, _ := db.Pool.Query(ctx, "SELECT note FROM "+side)
			notes, err = pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil || len(notes) != 1 || notes[0] != "before" {
				t.Fatalf("side table: %v (%v), want only the caller's own row", notes, err)
			}
			if _, err := db.Pool.Exec(ctx, "TRUNCATE "+side); err != nil {
				t.Fatal(err)
			}
			res, err := request(ctx, db, s, key, ok(201, "retry"), nil, nil)
			if err != nil || res.Replayed {
				t.Fatalf("retry: %+v %v", res, err)
			}
		})
	}
}

// A caller that recovers from a panicking operation and commits stores
// neither the key nor the operation's writes.
func TestCommitAfterPanicStoresNothing(t *testing.T) { eachDB(t, testCommitAfterPanicStoresNothing) }

func testCommitAfterPanicStoresNothing(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	side := db.Table + "_side"
	if _, err := db.Pool.Exec(ctx, "CREATE TABLE "+side+" (note text)"); err != nil {
		t.Fatal(err)
	}
	key := pgidem.Key{Subject: "user-1", Value: "panics"}
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit
	func() {
		defer func() { _ = recover() }()
		_, _ = s.Do(ctx, pgxidem.Wrap(tx), key, func(ctx context.Context) (pgidem.Response, error) {
			if _, err := tx.Exec(ctx, "INSERT INTO "+side+" VALUES ('partial')"); err != nil {
				t.Error(err)
			}
			panic("boom")
		})
	}()
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var keys, notes int
	if err := db.Pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM "+db.Table+"), (SELECT count(*) FROM "+side+")").Scan(&keys, &notes); err != nil || keys != 0 || notes != 0 {
		t.Fatalf("after panic and commit: %d keys, %d side rows (%v); want none", keys, notes, err)
	}
	if res, err := request(ctx, db, s, key, ok(201, "retry"), nil, nil); err != nil || res.Replayed {
		t.Fatalf("retry: %+v %v", res, err)
	}
}

// Scenario 15: expired keys are treated as new and removed by Cleanup.
func TestExpiryAndCleanup(t *testing.T) { eachDB(t, testExpiryAndCleanup) }

func testExpiryAndCleanup(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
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

func TestEmptyBodyReplays(t *testing.T) { eachDB(t, testEmptyBodyReplays) }

func testEmptyBodyReplays(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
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

func TestDatabaseSQLAdapter(t *testing.T) { eachDB(t, testDatabaseSQLAdapter) }

func testDatabaseSQLAdapter(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	eachSQLDriver(t, db, func(t *testing.T, sqlDB *sql.DB) {
		key := pgidem.Key{Subject: "user-1", Value: "key-" + t.Name(), Request: []byte("a")}
		run := func(key pgidem.Key, body string) (pgidem.Result, error) {
			t.Helper()
			tx, err := sqlDB.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback() //nolint:errcheck // no-op after commit
			res, err := s.Do(ctx, sqlidem.Wrap(tx), key,
				func(context.Context) (pgidem.Response, error) { return ok(201, body), nil })
			if err != nil {
				return res, err
			}
			return res, tx.Commit()
		}
		if res, err := run(key, "first"); err != nil || res.Replayed {
			t.Fatalf("first: %+v %v", res, err)
		}
		if res, err := run(key, "second"); err != nil || !res.Replayed || string(res.Body) != "first" {
			t.Fatalf("second: %+v %v", res, err)
		}
		other := key
		other.Request = []byte("b")
		if _, err := run(other, "third"); !errors.Is(err, pgidem.ErrConflict) {
			t.Fatalf("different request: %v, want ErrConflict", err)
		}
	})
}
