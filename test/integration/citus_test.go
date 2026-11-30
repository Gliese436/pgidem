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
		n, err := s.Cleanup(ctx, pgxidem.Wrap(db.Pool), 1)
		if err != nil || n == 0 {
			t.Fatalf("cleanup removed %d rows (%v)", n, err)
		}
		var left int
		if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM "+db.Table).Scan(&left); err != nil || left != 0 {
			t.Fatalf("rows left: %d (%v), want 0", left, err)
		}
	})
}
