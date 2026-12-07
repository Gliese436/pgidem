package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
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
func TestLockTimeoutReturnsInProgress(t *testing.T) { eachDB(t, testLockTimeoutReturnsInProgress) }

func testLockTimeoutReturnsInProgress(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	waiting := newStore(t, db, time.Hour)
	failFast, err := pgidem.New(pgidem.Config{Table: db.Table, Distributed: db.Distributed, Secret: []byte("integration-secret"), LockTimeout: 50 * time.Millisecond})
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
	eachDB(t, testInProgressLeavesTransactionUsable)
}

func testInProgressLeavesTransactionUsable(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	failFast, err := pgidem.New(pgidem.Config{Table: db.Table, Distributed: db.Distributed, Secret: []byte("integration-secret"), LockTimeout: 50 * time.Millisecond})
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

// LockTimeout also applies when the transaction already has a connection to
// the worker that holds the key, as it does on Citus after earlier writes to
// the same shard.
func TestLockTimeoutAfterEarlierWrite(t *testing.T) { eachDB(t, testLockTimeoutAfterEarlierWrite) }

func testLockTimeoutAfterEarlierWrite(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	failFast, err := pgidem.New(pgidem.Config{Table: db.Table, Distributed: db.Distributed, Secret: []byte("integration-secret"), LockTimeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	hot := pgidem.Key{Subject: "user-1", Value: "hot"}
	release := holdKey(t, db, newStore(t, db, time.Hour), hot)
	defer release()

	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // test cleanup
	// Same subject, so the same shard: this opens the worker connection first.
	if _, err := failFast.Do(ctx, pgxidem.Wrap(tx), pgidem.Key{Subject: "user-1", Value: "cold"}, func(context.Context) (pgidem.Response, error) {
		return ok(201, ""), nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := failFast.Do(ctx, pgxidem.Wrap(tx), hot, func(context.Context) (pgidem.Response, error) {
		return ok(500, "dup"), nil
	}); !errors.Is(err, pgidem.ErrInProgress) {
		t.Fatalf("got %v, want ErrInProgress", err)
	}
}

// LockTimeout must not leak into the rest of the caller's transaction.
func TestLockTimeoutIsRestored(t *testing.T) { eachDB(t, testLockTimeoutIsRestored) }

func testLockTimeoutIsRestored(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s, err := pgidem.New(pgidem.Config{Table: db.Table, Distributed: db.Distributed, LockTimeout: 50 * time.Millisecond})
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
func TestRepeatableReadReturnsErrRetry(t *testing.T) { eachDB(t, testRepeatableReadReturnsErrRetry) }

func testRepeatableReadReturnsErrRetry(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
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
func TestReadOnlyReturnsErrNotPrimary(t *testing.T) { eachDB(t, testReadOnlyReturnsErrNotPrimary) }

func testReadOnlyReturnsErrNotPrimary(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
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

	// Through database/sql the SQLSTATE comes from each driver's own error type.
	eachSQLDriver(t, db, func(t *testing.T, sqlDB *sql.DB) {
		stx, err := sqlDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		defer stx.Rollback() //nolint:errcheck // test cleanup
		if _, err := s.Do(ctx, sqlidem.Wrap(stx), key, noop); !errors.Is(err, pgidem.ErrNotPrimary) {
			t.Fatalf("got %v, want ErrNotPrimary", err)
		}
	})
}

func TestCheck(t *testing.T) { eachDB(t, testCheck) }

func testCheck(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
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

// #18: Check rejects a table pgidem cannot rely on, and accepts additions
// that leave its statements working.
func TestCheckSchema(t *testing.T) { eachDB(t, testCheckSchema) }

func testCheckSchema(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	ns := db.Table[:strings.IndexByte(db.Table, '.')]
	const cols = `subject text NOT NULL, key text NOT NULL, request_hash bytea NOT NULL,
		status integer, response bytea, headers jsonb, created_at timestamptz NOT NULL DEFAULT now(),
		expires_at timestamptz NOT NULL`

	for _, tc := range []struct {
		name, ddl, want string // ddl is run with {t} set to the table; want "" means Check passes
	}{
		{"extra columns and reversed key", `CREATE TABLE {t} (id bigserial PRIMARY KEY, note text, tenant int NOT NULL DEFAULT 0, ` + cols + `, UNIQUE (key, subject))`, ""},
		{"no unique index", `CREATE TABLE {t} (` + cols + `)`, "no unique index on (subject, key)"},
		{"unique on one column", `CREATE TABLE {t} (` + cols + `, UNIQUE (key))`, "no unique index on (subject, key)"},
		{"partial unique index", `CREATE TABLE {t} (` + cols + `); CREATE UNIQUE INDEX ON {t} (subject, key) WHERE status IS NOT NULL`, "no unique index on (subject, key)"},
		{"deferrable unique", `CREATE TABLE {t} (` + cols + `, UNIQUE (subject, key) DEFERRABLE)`, "no unique index on (subject, key)"},
		{"missing column", `CREATE TABLE {t} (subject text, key text, request_hash bytea, status integer, response bytea, expires_at timestamptz, PRIMARY KEY (subject, key))`, "column created_at is missing"},
		{"no headers column", `CREATE TABLE {t} (` + strings.Replace(cols, "headers jsonb, ", "", 1) + `, PRIMARY KEY (subject, key))`, "column headers is missing"},
		{"wrong type", `CREATE TABLE {t} (` + strings.Replace(cols, "status integer", "status text", 1) + `, PRIMARY KEY (subject, key))`, "column status has type text, want integer"},
		{"not null status", `CREATE TABLE {t} (` + strings.Replace(cols, "status integer", "status integer NOT NULL", 1) + `, PRIMARY KEY (subject, key))`, "column status must allow NULL"},
		{"required extra column", `CREATE TABLE {t} (` + cols + `, tenant int NOT NULL, PRIMARY KEY (subject, key))`, "column tenant is NOT NULL without a default"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := ns + ".t_" + strings.ReplaceAll(tc.name, " ", "_")
			if _, err := db.Pool.Exec(ctx, strings.ReplaceAll(tc.ddl, "{t}", table)); err != nil {
				t.Fatal(err)
			}
			s, err := pgidem.New(pgidem.Config{Table: table})
			if err != nil {
				t.Fatal(err)
			}
			err = s.Check(ctx, pgxidem.Wrap(db.Pool))
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("got %v, want nil", err)
			case tc.want != "" && (!errors.Is(err, pgidem.ErrBadSchema) || !strings.Contains(err.Error(), tc.want)):
				t.Fatalf("got %v, want ErrBadSchema mentioning %q", err, tc.want)
			}
		})
	}

	// The same query through database/sql, which cannot scan NULL into a string.
	eachSQLDriver(t, db, func(t *testing.T, sqlDB *sql.DB) {
		if err := newStore(t, db, time.Hour).Check(ctx, sqlidem.Wrap(sqlDB)); err != nil {
			t.Fatal(err)
		}
	})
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
func TestDoManyRunsOnceAndReplays(t *testing.T) { eachDB(t, testDoManyRunsOnceAndReplays) }

func testDoManyRunsOnceAndReplays(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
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

func TestDoManyRejectsBadGroups(t *testing.T) { eachDB(t, testDoManyRejectsBadGroups) }

func testDoManyRejectsBadGroups(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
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
func TestDoManyOppositeOrderNoDeadlock(t *testing.T) { eachDB(t, testDoManyOppositeOrderNoDeadlock) }

func testDoManyOppositeOrderNoDeadlock(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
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

// #16: the batch statements round-trip subjects, statuses and bodies that
// need escaping or line wrapping, through both adapters.
func TestDoManyBatchEncoding(t *testing.T) { eachDB(t, testDoManyBatchEncoding) }

func testDoManyBatchEncoding(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	subjects := []string{`quote"d`, `back\slash`, "{brace,comma}", "NULL", "공백 있는 주체"}
	long := strings.Repeat("0123456789", 50) // base64 longer than one 76-char line
	keys := make([]pgidem.Key, len(subjects))
	want := make([]pgidem.Response, len(keys))
	for i := range keys {
		keys[i] = pgidem.Key{Subject: subjects[i], Value: "k\\" + strconv.Itoa(i)}
		want[i] = pgidem.Response{Status: 200 + i, Body: []byte(subjects[i] + long)}
	}
	want[0].Body = nil // stored as empty, not NULL

	run := func(tx pgidem.DB) ([]pgidem.Result, error) {
		return s.DoMany(ctx, tx, keys, func(context.Context) ([]pgidem.Response, error) { return want, nil })
	}
	ptx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run(pgxidem.Wrap(ptx)); err != nil {
		t.Fatal(err)
	}
	if err := ptx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	eachSQLDriver(t, db, func(t *testing.T, sqlDB *sql.DB) {
		stx, err := sqlDB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer stx.Rollback() //nolint:errcheck // test cleanup
		got, err := run(sqlidem.Wrap(stx))
		if err != nil {
			t.Fatal(err)
		}
		for i, r := range got {
			if !r.Replayed || r.Status != want[i].Status || string(r.Body) != string(want[i].Body) || r.Body == nil {
				t.Errorf("key %d (%q): got %+v, want replay of %+v", i, keys[i].Subject, r, want[i])
			}
		}

		// New keys saved and replayed through this driver alone.
		fresh := make([]pgidem.Key, len(keys))
		for i, k := range keys {
			fresh[i] = pgidem.Key{Subject: k.Subject, Value: k.Value + "-" + t.Name()} // the subtest name holds the driver
		}
		for round := range 2 {
			tx, err := sqlDB.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			got, err := s.DoMany(ctx, sqlidem.Wrap(tx), fresh, func(context.Context) ([]pgidem.Response, error) { return want, nil })
			if err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			for i, r := range got {
				if r.Replayed != (round == 1) || r.Status != want[i].Status || string(r.Body) != string(want[i].Body) {
					t.Errorf("round %d, key %d: got %+v, want %+v", round, i, r, want[i])
				}
			}
		}
	})
}

// #16: concurrent batches over the same keys in different orders never
// deadlock: one runs, the rest wait and replay.
func TestDoManyShuffledStorm(t *testing.T) { eachDB(t, testDoManyShuffledStorm) }

func testDoManyShuffledStorm(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	base := make([]pgidem.Key, 20)
	for i := range base {
		base[i] = pgidem.Key{Subject: "s" + strconv.Itoa(i%3), Value: "k" + strconv.Itoa(i)}
	}
	var runs atomic.Int32
	var wg sync.WaitGroup
	errs := make([]error, 10)
	for g := range errs {
		keys := append([]pgidem.Key(nil), base...)
		rand.New(rand.NewPCG(uint64(g), 1)).Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
		wg.Add(1)
		go func() {
			defer wg.Done()
			bodies := make([]string, len(keys))
			for i, k := range keys {
				bodies[i] = k.Value
			}
			var res []pgidem.Result
			res, errs[g] = doMany(ctx, db, s, keys, bodies, func() {
				runs.Add(1)
				time.Sleep(20 * time.Millisecond)
			})
			for i, r := range res {
				if string(r.Body) != keys[i].Value {
					errs[g] = fmt.Errorf("key %s got body %q", keys[i].Value, r.Body)
				}
			}
		}()
	}
	wg.Wait()
	for g, err := range errs {
		if err != nil {
			t.Fatalf("batch %d: %v", g, err)
		}
	}
	if n := runs.Load(); n != 1 {
		t.Fatalf("operation ran %d times, want 1", n)
	}
}

// The longest subject and key fit the primary key index even when they do
// not compress, through the per-key and the batch statements.
func TestLongestKeysFitTheIndex(t *testing.T) { eachDB(t, testLongestKeysFitTheIndex) }

func testLongestKeysFitTheIndex(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	random := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte('!' + rand.IntN('~'-'!'+1)) // printable ASCII, incompressible
		}
		return string(b)
	}
	keys := []pgidem.Key{
		{Subject: random(pgidem.MaxSubjectLen), Value: random(pgidem.MaxKeyLen)},
		{Subject: random(pgidem.MaxSubjectLen), Value: random(pgidem.MaxKeyLen)},
	}
	if _, err := request(ctx, db, s, keys[0], ok(201, ""), nil, nil); err != nil {
		t.Fatalf("Do: %v", err)
	}
	if _, err := doMany(ctx, db, s, keys[1:], []string{""}, nil); err != nil {
		t.Fatalf("DoMany, one key: %v", err)
	}
	keys[1].Value = random(pgidem.MaxKeyLen)
	keys = append(keys, pgidem.Key{Subject: random(pgidem.MaxSubjectLen), Value: random(pgidem.MaxKeyLen)})
	if _, err := doMany(ctx, db, s, keys[1:], []string{"", ""}, nil); err != nil {
		t.Fatalf("DoMany, batch: %v", err)
	}
}
