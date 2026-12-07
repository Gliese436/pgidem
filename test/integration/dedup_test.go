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

func message(value, text string, window time.Duration) pgidem.Key {
	return pgidem.Key{Subject: "user-1", Value: value, Scope: "messages.create", Request: []byte(`{"text":"` + text + `"}`),
		Dedup: &pgidem.Dedup{Content: []byte(text), Window: window}}
}

// Scenario 16: a double tap sends the same content under a new key.
func TestDedupNewKeyReplays(t *testing.T) { eachDB(t, testDedupNewKeyReplays) }

func testDedupNewKeyReplays(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	first, err := request(ctx, db, s, message("key-1", "hello", time.Minute), ok(201, "first"), nil, nil)
	if err != nil || first.Replayed {
		t.Fatalf("first: %+v %v", first, err)
	}
	second, err := request(ctx, db, s, message("key-2", "hello", time.Minute), ok(500, "must not run"), nil, nil)
	if err != nil || !second.Replayed || !second.Duplicate || second.Status != 201 || string(second.Body) != "first" {
		t.Fatalf("second: %+v %v", second, err)
	}
	retry, err := request(ctx, db, s, message("key-2", "hello", time.Minute), ok(500, "must not run"), nil, nil)
	if err != nil || !retry.Replayed || string(retry.Body) != "first" {
		t.Fatalf("retry of the second key: %+v %v", retry, err)
	}
	keyless, err := request(ctx, db, s, message("", "hello", time.Minute), ok(500, "must not run"), nil, nil)
	if err != nil || !keyless.Duplicate || string(keyless.Body) != "first" {
		t.Fatalf("without a key: %+v %v", keyless, err)
	}
}

// Scenario 17: repeats with different keys arrive while the first runs. They
// wait for it and replay its response; with LockTimeout they fail fast.
func TestDedupConcurrentRepeatsWait(t *testing.T) { eachDB(t, testDedupConcurrentRepeatsWait) }

func testDedupConcurrentRepeatsWait(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	release := holdKey(t, db, s, message("key-0", "hello", time.Minute))

	failFast, err := pgidem.New(pgidem.Config{Table: db.Table, Distributed: db.Distributed, Secret: []byte("integration-secret"), LockTimeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := request(ctx, db, failFast, message("key-x", "hello", time.Minute), ok(500, "dup"), nil, nil); !errors.Is(err, pgidem.ErrInProgress) {
		t.Fatalf("with LockTimeout: %v, want ErrInProgress", err)
	}

	const n = 5
	var ran atomic.Int32
	var wg sync.WaitGroup
	results, errs := make([]pgidem.Result, n), make([]error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = request(ctx, db, s, message("key-"+string(rune('a'+i)), "hello", time.Minute),
				ok(500, "dup"), nil, func() { ran.Add(1) })
		}()
	}
	db.WaitForLock(t)
	release()
	wg.Wait()
	for i := range n {
		if errs[i] != nil || !results[i].Duplicate || string(results[i].Body) != "holder" {
			t.Errorf("repeat %d: %+v %v", i, results[i], errs[i])
		}
	}
	if ran.Load() != 0 {
		t.Fatalf("%d repeats ran", ran.Load())
	}
}

// Scenario 18: after Window the same content is a new request.
func TestDedupWindowExpires(t *testing.T) { eachDB(t, testDedupWindowExpires) }

func testDedupWindowExpires(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	const window = 300 * time.Millisecond
	if _, err := request(ctx, db, s, message("key-1", "hello", window), ok(201, "first"), nil, nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(window + 100*time.Millisecond)
	res, err := request(ctx, db, s, message("key-2", "hello", window), ok(201, "second"), nil, nil)
	if err != nil || res.Replayed || string(res.Body) != "second" {
		t.Fatalf("after the window: %+v %v", res, err)
	}
	// The key outlives the window.
	res, err = request(ctx, db, s, message("key-1", "hello", window), ok(500, "must not run"), nil, nil)
	if err != nil || !res.Replayed || res.Duplicate || string(res.Body) != "first" {
		t.Fatalf("retry of the first key: %+v %v", res, err)
	}
}

// Scenario 21: Window counts from when the response is saved, not from when
// the request started, so a slow request still catches its repeats.
func TestDedupWindowFromSave(t *testing.T) { eachDB(t, testDedupWindowFromSave) }

func testDedupWindowFromSave(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	const window = 300 * time.Millisecond
	slow := func() { time.Sleep(2 * window) }
	if _, err := request(ctx, db, s, message("key-1", "hello", window), ok(201, "slow"), nil, slow); err != nil {
		t.Fatal(err)
	}
	res, err := request(ctx, db, s, message("key-2", "hello", window), ok(500, "must not run"), nil, nil)
	if err != nil || !res.Duplicate || string(res.Body) != "slow" {
		t.Fatalf("right after a slow request: %+v %v", res, err)
	}
}

// Scenario 19: the first request fails while a repeat waits; the repeat runs.
func TestDedupRunsAfterRollback(t *testing.T) { eachDB(t, testDedupRunsAfterRollback) }

func testDedupRunsAfterRollback(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	entered, gate := make(chan struct{}), make(chan struct{})
	first := make(chan error, 1)
	go func() {
		_, err := request(ctx, db, s, message("key-1", "hello", time.Minute), pgidem.Response{}, errBoom, func() { close(entered); <-gate })
		first <- err
	}()
	<-entered
	second := make(chan pgidem.Result, 1)
	secondErr := make(chan error, 1)
	go func() {
		res, err := request(ctx, db, s, message("key-2", "hello", time.Minute), ok(201, "second"), nil, nil)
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

// Content keys expire after Window, so Cleanup removes them.
func TestDedupCleanup(t *testing.T) { eachDB(t, testDedupCleanup) }

func testDedupCleanup(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	if _, err := request(ctx, db, s, message("", "hello", 50*time.Millisecond), ok(201, "x"), nil, nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond)
	n, err := s.Cleanup(ctx, pgxidem.Wrap(db.Pool), 100)
	if err != nil || n != 1 {
		t.Fatalf("cleanup: %d %v, want 1", n, err)
	}
}

// A repeat replays the first response's headers too.
func TestDedupReplaysHeaders(t *testing.T) { eachDB(t, testDedupReplaysHeaders) }

func testDedupReplaysHeaders(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	first := pgidem.Response{Status: 201, Body: []byte("first"), Headers: map[string][]string{"Location": {"/messages/1"}}}
	if _, err := request(ctx, db, s, message("key-1", "hello", time.Minute), first, nil, nil); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"key-2", "key-2", ""} {
		res, err := request(ctx, db, s, message(value, "hello", time.Minute), ok(500, "must not run"), nil, nil)
		if err != nil || !res.Replayed || len(res.Headers["Location"]) != 1 || res.Headers["Location"][0] != "/messages/1" {
			t.Fatalf("key %q: %+v %v", value, res, err)
		}
	}
}
