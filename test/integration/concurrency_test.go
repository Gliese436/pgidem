package integration

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/internal/pgtest"
	"github.com/Gliese436/pgidem/pgxidem"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Many concurrent requests with one key: the operation runs exactly once and
// every request sees the same response.
func TestConcurrentStormRunsOnce(t *testing.T) { eachDB(t, testConcurrentStormRunsOnce) }

func testConcurrentStormRunsOnce(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	key := pgidem.Key{Subject: "user-1", Value: "storm", Scope: "orders.create", Request: []byte("a")}

	const n = 50
	var runs atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	bodies := make([]string, n)
	errs := make([]error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			tx, err := db.Pool.Begin(ctx)
			if err != nil {
				errs[i] = err
				return
			}
			defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit
			res, err := s.Do(ctx, pgxidem.Wrap(tx), key, func(context.Context) (pgidem.Response, error) {
				runs.Add(1)
				time.Sleep(20 * time.Millisecond) // widen the race window
				return ok(201, "winner-"+strconv.Itoa(i)), nil
			})
			if err == nil {
				err = tx.Commit(ctx)
			}
			bodies[i], errs[i] = string(res.Body), err
		}()
	}
	close(start)
	wg.Wait()

	if got := runs.Load(); got != 1 {
		t.Fatalf("operation ran %d times, want 1", got)
	}
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("request %d: %v", i, errs[i])
		}
		if bodies[i] != bodies[0] {
			t.Fatalf("request %d got %q, request 0 got %q", i, bodies[i], bodies[0])
		}
	}
}

// Under REPEATABLE READ a waiting duplicate gets a serialization failure
// instead of a replay. It must not run, and a retry must replay.
func TestRepeatableReadDuplicateFailsSafely(t *testing.T) {
	eachDB(t, testRepeatableReadDuplicateFailsSafely)
}

func testRepeatableReadDuplicateFailsSafely(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	key := pgidem.Key{Subject: "user-1", Value: "key-1"}

	entered, gate := make(chan struct{}), make(chan struct{})
	first := make(chan error, 1)
	go func() {
		_, err := request(ctx, db, s, key, ok(201, "first"), nil, func() { close(entered); <-gate })
		first <- err
	}()
	<-entered

	secondErr := make(chan error, 1)
	var secondRan atomic.Bool
	go func() {
		tx, err := db.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
		if err != nil {
			secondErr <- err
			return
		}
		defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit
		_, err = s.Do(ctx, pgxidem.Wrap(tx), key, func(context.Context) (pgidem.Response, error) {
			secondRan.Store(true)
			return ok(500, "second"), nil
		})
		secondErr <- err
	}()

	db.WaitForLock(t)
	close(gate)
	if err := <-first; err != nil {
		t.Fatalf("first: %v", err)
	}
	err := <-secondErr
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "40001" {
		t.Fatalf("second: %v, want SQLSTATE 40001", err)
	}
	if secondRan.Load() {
		t.Fatal("second operation ran")
	}

	res, err := request(ctx, db, s, key, ok(500, "retry"), nil, nil)
	if err != nil || !res.Replayed || string(res.Body) != "first" {
		t.Fatalf("retry: %+v %v", res, err)
	}
}
