package integration

import (
	"context"
	"database/sql"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/internal/pgtest"
	"github.com/Gliese436/pgidem/pgxidem"
	"github.com/Gliese436/pgidem/sqlidem"
)

// doManyResponses runs DoMany in its own transaction, answering with resps,
// and commits on success.
func doManyResponses(ctx context.Context, db *pgtest.DB, s *pgidem.Store, keys []pgidem.Key, resps []pgidem.Response) ([]pgidem.Result, error) {
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit
	res, err := s.DoMany(ctx, pgxidem.Wrap(tx), keys, func(context.Context) ([]pgidem.Response, error) { return resps, nil })
	if err != nil {
		return nil, err
	}
	return res, tx.Commit(ctx)
}

// DoMany replays each key's headers, like Do, through every driver.
func TestDoManyReplaysHeaders(t *testing.T) { eachDB(t, testDoManyReplaysHeaders) }

func testDoManyReplaysHeaders(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	keys := []pgidem.Key{{Subject: "u", Value: "b"}, {Subject: "u", Value: "a"}, {Subject: "u", Value: "c"}}
	want := []pgidem.Response{
		{Status: 201, Body: []byte("b"), Headers: map[string][]string{"location": {"/items/b"}, "x-note": {`quote"d`, `back\slash,{}`}}},
		{Status: 201, Body: []byte("a"), Headers: map[string][]string{"location": {"/items/a"}}},
		{Status: 204}, // no headers
	}
	if _, err := doManyResponses(ctx, db, s, keys, want); err != nil {
		t.Fatal(err)
	}

	check := func(t *testing.T, got []pgidem.Result, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		for i, r := range got {
			if !r.Replayed || r.Status != want[i].Status || !reflect.DeepEqual(r.Headers, want[i].Headers) {
				t.Errorf("key %d: got %+v, want replay of %+v", i, r, want[i])
			}
		}
	}
	got, err := doManyResponses(ctx, db, s, keys, nil)
	check(t, got, err)
	eachSQLDriver(t, db, func(t *testing.T, sqlDB *sql.DB) {
		tx, err := sqlDB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback() //nolint:errcheck // test cleanup
		got, err := s.DoMany(ctx, sqlidem.Wrap(tx), keys, nil)
		check(t, got, err)
	})

	// A key saved by DoMany replays its headers through Do as well.
	res, err := request(ctx, db, s, keys[0], ok(500, "must not run"), nil, nil)
	if err != nil || !res.Replayed || !reflect.DeepEqual(res.Headers, want[0].Headers) {
		t.Fatalf("Do after DoMany: %+v %v", res, err)
	}
}

// An expired key taken over by DoMany does not keep the headers of the
// response it held before.
func TestDoManyTakeoverDropsOldHeaders(t *testing.T) { eachDB(t, testDoManyTakeoverDropsOldHeaders) }

func testDoManyTakeoverDropsOldHeaders(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	const ttl = 200 * time.Millisecond
	s := newStore(t, db, ttl)
	keys := []pgidem.Key{{Subject: "u", Value: "a"}, {Subject: "u", Value: "b"}}
	old := pgidem.Response{Status: 201, Headers: map[string][]string{"location": {"/old"}}}
	if _, err := request(ctx, db, s, keys[0], old, nil, nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(ttl + 100*time.Millisecond)

	if _, err := doManyResponses(ctx, db, s, keys, []pgidem.Response{ok(200, "a"), ok(200, "b")}); err != nil {
		t.Fatal(err)
	}
	res, err := request(ctx, db, s, keys[0], ok(500, "must not run"), nil, nil)
	if err != nil || !res.Replayed || res.Status != 200 || len(res.Headers) != 0 {
		t.Fatalf("replay after takeover: %+v %v, want status 200 without headers", res, err)
	}
}

// Inspect reports a key's state through every driver, and forgets it once
// it has expired.
func TestInspect(t *testing.T) { eachDB(t, testInspect) }

func testInspect(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	const ttl = 300 * time.Millisecond
	s := newStore(t, db, ttl)
	pool := pgxidem.Wrap(db.Pool)

	st, err := s.Inspect(ctx, pool, "u", "k")
	if err != nil || st.Exists {
		t.Fatalf("unknown key: %+v %v", st, err)
	}
	key := pgidem.Key{Subject: "u", Value: "k"}
	resp := pgidem.Response{Status: 201, Body: []byte("made"), Headers: map[string][]string{"location": {"/k"}}}
	if _, err := request(ctx, db, s, key, resp, nil, nil); err != nil {
		t.Fatal(err)
	}
	check := func(t *testing.T, st pgidem.KeyStatus, err error) {
		t.Helper()
		if err != nil || !st.Exists || !st.Completed || st.Status != 201 || string(st.Body) != "made" ||
			!reflect.DeepEqual(st.Headers, resp.Headers) {
			t.Fatalf("completed key: %+v %v", st, err)
		}
	}
	st, err = s.Inspect(ctx, pool, "u", "k")
	check(t, st, err)
	eachSQLDriver(t, db, func(t *testing.T, sqlDB *sql.DB) {
		st, err := s.Inspect(ctx, sqlidem.Wrap(sqlDB), "u", "k")
		check(t, st, err)
	})

	time.Sleep(ttl + 100*time.Millisecond)
	st, err = s.Inspect(ctx, pool, "u", "k")
	if err != nil || st.Exists {
		t.Fatalf("expired key: %+v %v", st, err)
	}
}

// RunCleanup works off a backlog larger than one batch in a single round,
// and reports every batch to Hooks.OnCleanup.
func TestRunCleanupDrainsBacklog(t *testing.T) { eachDB(t, testRunCleanupDrainsBacklog) }

func testRunCleanupDrainsBacklog(t *testing.T, db *pgtest.DB) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var deleted atomic.Int64
	s, err := pgidem.New(pgidem.Config{Table: db.Table, Distributed: db.Distributed, TTL: time.Millisecond,
		Hooks: pgidem.Hooks{OnCleanup: func(_ context.Context, n int64) { deleted.Add(n) }}})
	if err != nil {
		t.Fatal(err)
	}
	const keys = 7
	for i := range keys {
		if _, err := request(ctx, db, s, pgidem.Key{Subject: "u", Value: string(rune('a' + i))}, ok(200, ""), nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(50 * time.Millisecond)

	const interval = 500 * time.Millisecond
	start := time.Now()
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.RunCleanup(ctx, pgxidem.Wrap(db.Pool), interval, 3, func(err error) { t.Errorf("cleanup: %v", err) })
	}()
	// The first round starts after one interval. Without draining, the
	// third batch would only come after three.
	for deleted.Load() < keys && time.Since(start) < 2*interval-50*time.Millisecond {
		time.Sleep(10 * time.Millisecond)
	}
	if n := deleted.Load(); n != keys {
		t.Errorf("deleted %d keys in the first round, want %d", n, keys)
	}
	cancel()
	<-done
}
