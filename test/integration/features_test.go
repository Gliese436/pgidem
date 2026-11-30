package integration

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/internal/pgtest"
	"github.com/Gliese436/pgidem/pgxidem"
	"github.com/Gliese436/pgidem/sqlidem"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// holdKey starts a request that claims key and blocks inside the operation
// until the returned release function is called.
func holdKey(t *testing.T, db *pgtest.DB, s *pgidem.Store, key pgidem.Key) (release func()) {
	t.Helper()
	entered, gate := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := request(context.Background(), db, s, key, ok(201, "holder"), nil, func() { close(entered); <-gate })
		done <- err
	}()
	<-entered
	return func() {
		close(gate)
		if err := <-done; err != nil {
			t.Errorf("holder: %v", err)
		}
	}
}

// #2, #3: a bounded wait fails with ErrInProgress and keeps the driver error.
func TestLockTimeoutReturnsInProgress(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	waiting := newStore(t, db, time.Hour)
	failFast, err := pgidem.New(pgidem.Config{Table: db.Table, Secret: []byte("integration-secret"), LockTimeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	key := pgidem.Key{Subject: "user-1", Value: "key-1"}
	release := holdKey(t, db, waiting, key)
	defer release()

	var ran atomic.Bool
	start := time.Now()
	_, err = request(ctx, db, failFast, key, ok(500, "dup"), nil, func() { ran.Store(true) })
	var pgErr *pgconn.PgError
	if !errors.Is(err, pgidem.ErrInProgress) || !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
		t.Fatalf("got %v, want ErrInProgress wrapping SQLSTATE 55P03", err)
	}
	if ran.Load() {
		t.Fatal("duplicate operation ran")
	}
	if waited := time.Since(start); waited > 2*time.Second {
		t.Fatalf("waited %v, want about 50ms", waited)
	}
}

// #17: after ErrInProgress the caller's transaction is usable again, with
// its own lock_timeout, because Do rolled back to its savepoint.
func TestInProgressLeavesTransactionUsable(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	failFast, err := pgidem.New(pgidem.Config{Table: db.Table, Secret: []byte("integration-secret"), LockTimeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	key := pgidem.Key{Subject: "user-1", Value: "key-1"}
	release := holdKey(t, db, newStore(t, db, time.Hour), key)
	defer release()

	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // test cleanup
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout = '7s'"); err != nil {
		t.Fatal(err)
	}
	if _, err := failFast.Do(ctx, pgxidem.Wrap(tx), key, func(context.Context) (pgidem.Response, error) {
		return ok(500, "dup"), nil
	}); !errors.Is(err, pgidem.ErrInProgress) {
		t.Fatalf("got %v, want ErrInProgress", err)
	}
	var after string
	if err := tx.QueryRow(ctx, "SHOW lock_timeout").Scan(&after); err != nil || after != "7s" {
		t.Fatalf("lock_timeout after ErrInProgress: %q (%v), want 7s", after, err)
	}
}

// LockTimeout must not leak into the rest of the caller's transaction.
func TestLockTimeoutIsRestored(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	s, err := pgidem.New(pgidem.Config{Table: db.Table, LockTimeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // test cleanup
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout = '7s'"); err != nil {
		t.Fatal(err)
	}
	var during string
	_, err = s.Do(ctx, pgxidem.Wrap(tx), pgidem.Key{Subject: "user-1", Value: "key-1"}, func(ctx context.Context) (pgidem.Response, error) {
		return ok(201, ""), tx.QueryRow(ctx, "SHOW lock_timeout").Scan(&during)
	})
	if err != nil {
		t.Fatal(err)
	}
	var after string
	if err := tx.QueryRow(ctx, "SHOW lock_timeout").Scan(&after); err != nil {
		t.Fatal(err)
	}
	if during != "7s" || after != "7s" {
		t.Fatalf("lock_timeout during operation %q, after Do %q; want the caller's 7s", during, after)
	}
}

// #5: serialization failures are reported as ErrRetry.
func TestRepeatableReadReturnsErrRetry(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	s := newStore(t, db, time.Hour)
	key := pgidem.Key{Subject: "user-1", Value: "key-1"}
	release := holdKey(t, db, s, key)

	errc := make(chan error, 1)
	go func() {
		tx, err := db.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
		if err != nil {
			errc <- err
			return
		}
		defer tx.Rollback(ctx) //nolint:errcheck // aborted anyway
		_, err = s.Do(ctx, pgxidem.Wrap(tx), key, func(context.Context) (pgidem.Response, error) {
			return ok(500, "dup"), nil
		})
		errc <- err
	}()
	db.WaitForLock(t)
	release()
	if err := <-errc; !errors.Is(err, pgidem.ErrRetry) {
		t.Fatalf("got %v, want ErrRetry", err)
	}
}

// #9: writes on a read-only transaction are reported as ErrNotPrimary,
// through both adapters.
func TestReadOnlyReturnsErrNotPrimary(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	s := newStore(t, db, time.Hour)
	key := pgidem.Key{Subject: "user-1", Value: "key-1"}
	noop := func(context.Context) (pgidem.Response, error) { return ok(201, ""), nil }

	tx, err := db.Pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // test cleanup
	if _, err := s.Do(ctx, pgxidem.Wrap(tx), key, noop); !errors.Is(err, pgidem.ErrNotPrimary) {
		t.Fatalf("pgx: got %v, want ErrNotPrimary", err)
	}

	sqlDB, err := sql.Open("pgx", db.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()
	stx, err := sqlDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer stx.Rollback() //nolint:errcheck // test cleanup
	if _, err := s.Do(ctx, sqlidem.Wrap(stx), key, noop); !errors.Is(err, pgidem.ErrNotPrimary) {
		t.Fatalf("database/sql: got %v, want ErrNotPrimary", err)
	}
}

func TestCheck(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	if err := newStore(t, db, time.Hour).Check(ctx, pgxidem.Wrap(db.Pool)); err != nil {
		t.Fatalf("primary with table: %v", err)
	}
	missing, err := pgidem.New(pgidem.Config{Table: db.Table + "_missing"})
	if err != nil {
		t.Fatal(err)
	}
	if err := missing.Check(ctx, pgxidem.Wrap(db.Pool)); !errors.Is(err, pgidem.ErrNoTable) {
		t.Fatalf("missing table: %v, want ErrNoTable", err)
	}
}

// doMany runs DoMany in its own transaction and commits on success.
func doMany(ctx context.Context, db *pgtest.DB, s *pgidem.Store, keys []pgidem.Key, bodies []string, hold func()) ([]pgidem.Result, error) {
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit
	res, err := s.DoMany(ctx, pgxidem.Wrap(tx), keys, func(context.Context) ([]pgidem.Response, error) {
		if hold != nil {
			hold()
		}
		out := make([]pgidem.Response, len(bodies))
		for i, b := range bodies {
			out[i] = ok(201, b)
		}
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	return res, tx.Commit(ctx)
}

// #8: DoMany runs once for the whole group and replays it in caller order.
func TestDoManyRunsOnceAndReplays(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	s := newStore(t, db, time.Hour)
	keys := []pgidem.Key{{Subject: "u", Value: "b"}, {Subject: "u", Value: "a"}}

	first, err := doMany(ctx, db, s, keys, []string{"for-b", "for-a"}, nil)
	if err != nil || first[0].Replayed || string(first[0].Body) != "for-b" || string(first[1].Body) != "for-a" {
		t.Fatalf("first: %+v %v", first, err)
	}
	again, err := doMany(ctx, db, s, keys, []string{"x", "y"}, nil)
	if err != nil || !again[0].Replayed || string(again[0].Body) != "for-b" || string(again[1].Body) != "for-a" {
		t.Fatalf("replay: %+v %v", again, err)
	}
}

func TestDoManyRejectsBadGroups(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	s := newStore(t, db, time.Hour)
	if _, err := doMany(ctx, db, s, []pgidem.Key{{Subject: "u", Value: "a"}}, []string{"a"}, nil); err != nil {
		t.Fatal(err)
	}

	// "a" completed alone earlier, "b" is new: the groups differ.
	mixed := []pgidem.Key{{Subject: "u", Value: "a"}, {Subject: "u", Value: "b"}}
	if _, err := doMany(ctx, db, s, mixed, []string{"a", "b"}, nil); !errors.Is(err, pgidem.ErrConflict) {
		t.Fatalf("mixed group: %v, want ErrConflict", err)
	}
	dup := []pgidem.Key{{Subject: "u", Value: "c"}, {Subject: "u", Value: "c"}}
	if _, err := doMany(ctx, db, s, dup, []string{"c", "c"}, nil); !errors.Is(err, pgidem.ErrInvalidKey) {
		t.Fatalf("duplicate keys: %v, want ErrInvalidKey", err)
	}
	if _, err := doMany(ctx, db, s, []pgidem.Key{{Subject: "u", Value: "d"}}, []string{"1", "2"}, nil); err == nil {
		t.Fatal("wrong number of responses accepted")
	}
}

// #8: overlapping key sets given in opposite orders do not deadlock.
func TestDoManyOppositeOrderNoDeadlock(t *testing.T) {
	db, ctx := pgtest.New(t), context.Background()
	s := newStore(t, db, time.Hour)
	ab := []pgidem.Key{{Subject: "u", Value: "a"}, {Subject: "u", Value: "b"}}
	ba := []pgidem.Key{{Subject: "u", Value: "b"}, {Subject: "u", Value: "a"}}

	entered, gate := make(chan struct{}), make(chan struct{})
	firstErr := make(chan error, 1)
	go func() {
		_, err := doMany(ctx, db, s, ab, []string{"A", "B"}, func() { close(entered); <-gate })
		firstErr <- err
	}()
	<-entered

	second := make(chan []pgidem.Result, 1)
	secondErr := make(chan error, 1)
	go func() {
		res, err := doMany(ctx, db, s, ba, []string{"x", "y"}, nil)
		second <- res
		secondErr <- err
	}()
	db.WaitForLock(t)
	close(gate)
	if err := <-firstErr; err != nil {
		t.Fatalf("first: %v", err)
	}
	res, err := <-second, <-secondErr
	if err != nil || !res[0].Replayed || string(res[0].Body) != "B" || string(res[1].Body) != "A" {
		t.Fatalf("second: %+v %v", res, err)
	}
}
