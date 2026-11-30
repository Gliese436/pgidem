package integration

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/internal/pgtest"
	"github.com/Gliese436/pgidem/pgxidem"
	"github.com/jackc/pgx/v5"
)

// #10: the same guarantees on a Citus distributed table.
func TestCitus(t *testing.T) {
	db, ctx := pgtest.NewCitus(t), context.Background()
	const ttl = 300 * time.Millisecond
	s, err := pgidem.New(pgidem.Config{Table: db.Table, TTL: ttl, Secret: []byte("citus"), Distributed: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Check(ctx, pgxidem.Wrap(db.Pool)); err != nil {
		t.Fatalf("check: %v", err)
	}

	t.Run("replay and conflict", func(t *testing.T) {
		key := pgidem.Key{Subject: "user-1", Value: "key-1", Request: []byte("a")}
		if res, err := request(ctx, db, s, key, ok(201, "first"), nil, nil); err != nil || res.Replayed {
			t.Fatalf("first: %+v %v", res, err)
		}
		if res, err := request(ctx, db, s, key, ok(500, "x"), nil, nil); err != nil || !res.Replayed || string(res.Body) != "first" {
			t.Fatalf("replay: %+v %v", res, err)
		}
		other := key
		other.Request = []byte("b")
		if _, err := request(ctx, db, s, other, ok(201, ""), nil, nil); !errors.Is(err, pgidem.ErrConflict) {
			t.Fatalf("conflict: %v", err)
		}
	})

	t.Run("concurrent storm", func(t *testing.T) {
		key := pgidem.Key{Subject: "user-2", Value: "storm"}
		var runs atomic.Int32
		var wg sync.WaitGroup
		errs := make([]error, 20)
		for i := range errs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, errs[i] = request(ctx, db, s, key, ok(201, "once"), nil, func() {
					runs.Add(1)
					time.Sleep(20 * time.Millisecond)
				})
			}()
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("request %d: %v", i, err)
			}
		}
		if n := runs.Load(); n != 1 {
			t.Fatalf("operation ran %d times, want 1", n)
		}
	})

	t.Run("DoMany across shards", func(t *testing.T) {
		keys := []pgidem.Key{{Subject: "shard-a", Value: "k"}, {Subject: "shard-b", Value: "k"}, {Subject: "shard-c", Value: "k"}}
		if _, err := doMany(ctx, db, s, keys, []string{"a", "b", "c"}, nil); err != nil {
			t.Fatal(err)
		}
		res, err := doMany(ctx, db, s, keys, []string{"x", "y", "z"}, nil)
		if err != nil || !res[2].Replayed || string(res[2].Body) != "c" {
			t.Fatalf("replay: %+v %v", res, err)
		}
	})

	t.Run("commit after failure", func(t *testing.T) {
		key := pgidem.Key{Subject: "user-3", Value: "failed"}
		tx, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit
		if _, err := s.Do(ctx, pgxidem.Wrap(tx), key, func(context.Context) (pgidem.Response, error) {
			return pgidem.Response{}, errBoom
		}); !errors.Is(err, errBoom) {
			t.Fatalf("got %v, want errBoom", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		var n int
		if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM "+db.Table+" WHERE subject = 'user-3'").Scan(&n); err != nil || n != 0 {
			t.Fatalf("rows for failed key: %d (%v), want 0", n, err)
		}
	})

	t.Run("cleanup", func(t *testing.T) {
		time.Sleep(ttl + 100*time.Millisecond)
		if n, err := s.Cleanup(ctx, pgxidem.Wrap(db.Pool), 1); err != nil || n != 1 {
			t.Fatalf("cleanup with limit 1 removed %d rows (%v)", n, err)
		}
		if n, err := s.Cleanup(ctx, pgxidem.Wrap(db.Pool), 100); err != nil || n == 0 {
			t.Fatalf("cleanup removed %d rows (%v)", n, err)
		}
		var left int
		if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM "+db.Table).Scan(&left); err != nil || left != 0 {
			t.Fatalf("rows left: %d (%v), want 0", left, err)
		}
	})
}

// #14: on a distributed table Cleanup honors limit, deletes the oldest keys
// first, and keeps an expired key that a new request takes over while the
// delete is running.
func TestCitusCleanup(t *testing.T) {
	db, ctx := pgtest.NewCitus(t), context.Background()
	const ttl = 200 * time.Millisecond
	newDistributed := func(ttl time.Duration) *pgidem.Store {
		s, err := pgidem.New(pgidem.Config{Table: db.Table, TTL: ttl, Secret: []byte("citus"), Distributed: true})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	short, long := newDistributed(ttl), newDistributed(time.Hour)
	for _, v := range []string{"k1", "k2", "k3", "taken"} {
		if _, err := request(ctx, db, short, pgidem.Key{Subject: "s-" + v, Value: v}, ok(201, v), nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(ttl + 100*time.Millisecond)

	if n, err := short.Cleanup(ctx, pgxidem.Wrap(db.Pool), 2); err != nil || n != 2 {
		t.Fatalf("first batch removed %d (%v), want 2", n, err)
	}
	var left []string
	rows, _ := db.Pool.Query(ctx, "SELECT key FROM "+db.Table+" ORDER BY key")
	left, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(left) != 2 || left[0] != "k3" || left[1] != "taken" {
		t.Fatalf("after first batch: %v (%v), want the two newest keys", left, err)
	}

	// A new request takes over the expired key and holds it while Cleanup runs.
	taken := pgidem.Key{Subject: "s-taken", Value: "taken"}
	release := holdKey(t, db, long, taken)
	type result struct {
		n   int64
		err error
	}
	done := make(chan result, 1)
	go func() {
		n, err := short.Cleanup(ctx, pgxidem.Wrap(db.Pool), 100)
		done <- result{n, err}
	}()
	db.WaitForLock(t)
	release()
	if r := <-done; r.err != nil || r.n != 1 {
		t.Fatalf("second batch removed %d (%v), want only k3", r.n, r.err)
	}
	res, err := request(ctx, db, long, taken, ok(500, "must not run"), nil, nil)
	if err != nil || !res.Replayed || string(res.Body) != "holder" {
		t.Fatalf("taken-over key: %+v %v, want replay of the holder", res, err)
	}

	// The same wait, bounded by the caller's lock_timeout.
	busy := pgidem.Key{Subject: "s-busy", Value: "busy"}
	if _, err := request(ctx, db, short, busy, ok(201, "busy"), nil, nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(ttl + 100*time.Millisecond)
	release = holdKey(t, db, long, busy)
	defer release()
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // aborted by the timeout
	if _, err := tx.Exec(ctx, "SET LOCAL citus.propagate_set_commands = 'local'; SET LOCAL lock_timeout = '50ms'"); err != nil {
		t.Fatal(err)
	}
	if _, err := short.Cleanup(ctx, pgxidem.Wrap(tx), 100); !errors.Is(err, pgidem.ErrInProgress) {
		t.Fatalf("cleanup under lock_timeout: %v, want ErrInProgress", err)
	}
}
