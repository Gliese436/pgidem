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
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
)

// These tests use pgidem the way an application with its own request
// pipeline does: it opens the transaction, checks authorization itself, and
// calls Do around the business write.

// sharedTx is a transaction opened through database/sql (as an ORM such as
// ent uses it) together with the raw pgx connection underneath, which shares
// the transaction.
type sharedTx struct {
	tx  *sql.Tx
	raw *pgx.Conn
}

// beginShared opens a READ COMMITTED transaction on its own connection and
// returns it with the connection's pgx handle.
func beginShared(t *testing.T, ctx context.Context, sqlDB *sql.DB) sharedTx {
	t.Helper()
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	var raw *pgx.Conn
	if err := conn.Raw(func(driverConn any) error {
		raw = driverConn.(*stdlib.Conn).Conn()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return sharedTx{tx, raw}
}

// errForbidden stands for an application error, such as a 403.
var errForbidden = errors.New("forbidden")

// appError stands for a typed application error that fn returns.
type appError struct{ code string }

func (e *appError) Error() string { return e.code }

// Do works on the raw pgx connection of a database/sql transaction: the key,
// the response and the writes made through database/sql commit together.
func TestDoOnSharedConnection(t *testing.T) { eachDB(t, testDoOnSharedConnection) }

func testDoOnSharedConnection(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	side := db.Table + "_orders"
	if _, err := db.Pool.Exec(ctx, "CREATE TABLE "+side+" (n int)"); err != nil {
		t.Fatal(err)
	}
	sqlDB, err := sql.Open("pgx", db.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sqlDB.Close() })

	allowed := true
	runs := 0
	// request is one API call: authorize, then Do, then commit.
	request := func(body string, fail error) (pgidem.Result, error) {
		st := beginShared(t, ctx, sqlDB)
		// Checks that must hold for a replay too run before Do.
		if !allowed {
			return pgidem.Result{}, errForbidden
		}
		key := pgidem.Key{Subject: "user-1", Value: "key-1", Scope: "orders.create", Request: []byte(body)}
		res, err := s.Do(ctx, pgxidem.Wrap(st.raw), key, func(ctx context.Context) (pgidem.Response, error) {
			runs++
			// Conditions of the first execution only live in here.
			if _, err := st.tx.ExecContext(ctx, "INSERT INTO "+side+" VALUES ($1)", runs); err != nil {
				return pgidem.Response{}, err
			}
			if fail != nil {
				return pgidem.Response{}, fail
			}
			return ok(201, `{"order":1}`), nil
		})
		if err != nil {
			return res, err
		}
		return res, st.tx.Commit()
	}
	rows := func() int {
		var n int
		if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM "+side).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// An application error comes back unchanged and stores nothing.
	_, err = request(`{"plan":"day"}`, &appError{"coupon_used"})
	var appErr *appError
	if !errors.As(err, &appErr) || appErr.code != "coupon_used" || rows() != 0 {
		t.Fatalf("failed request: %v, %d rows", err, rows())
	}
	// The retry runs again and commits the write with the key.
	if res, err := request(`{"plan":"day"}`, nil); err != nil || res.Replayed || res.Status != 201 || rows() != 1 {
		t.Fatalf("first success: %+v %v, %d rows", res, err, rows())
	}
	// A retry replays the stored response without running fn.
	if res, err := request(`{"plan":"day"}`, errors.New("must not run")); err != nil || !res.Replayed ||
		res.Status != 201 || string(res.Body) != `{"order":1}` || runs != 2 || rows() != 1 {
		t.Fatalf("replay: %+v %v, ran %d times, %d rows", res, err, runs, rows())
	}
	// Another request under the same key conflicts.
	if _, err := request(`{"plan":"week"}`, nil); !errors.Is(err, pgidem.ErrConflict) {
		t.Fatalf("other request: %v, want ErrConflict", err)
	}
	// A replay is refused when the caller's own check fails now.
	allowed = false
	if _, err := request(`{"plan":"day"}`, nil); !errors.Is(err, errForbidden) {
		t.Fatalf("replay without permission: %v, want errForbidden", err)
	}
}

// With Config.LockTimeout zero, the transaction's own lock_timeout bounds the
// wait for a concurrent duplicate. The error is ErrInProgress and still
// carries the driver's SQLSTATE 55P03 for callers that map that code.
func TestCallerLockTimeout(t *testing.T) { eachDB(t, testCallerLockTimeout) }

func testCallerLockTimeout(t *testing.T, db *pgtest.DB) {
	ctx := context.Background()
	s := newStore(t, db, time.Hour)
	key := pgidem.Key{Subject: "user-1", Value: "key-1"}
	release := holdKey(t, db, s, key)
	defer release()

	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // test cleanup
	settings := []string{"SET LOCAL lock_timeout = '50ms'"}
	if db.Distributed {
		// Forward the setting to the worker that holds the key.
		settings = append([]string{"SET LOCAL citus.propagate_set_commands = 'local'"}, settings...)
	}
	for _, setting := range settings {
		if _, err := tx.Exec(ctx, setting); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	_, err = s.Do(ctx, pgxidem.Wrap(tx), key, func(context.Context) (pgidem.Response, error) {
		t.Error("duplicate ran")
		return ok(201, ""), nil
	})
	var pgErr *pgconn.PgError
	if !errors.Is(err, pgidem.ErrInProgress) || !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
		t.Fatalf("got %v, want ErrInProgress wrapping SQLSTATE 55P03", err)
	}
	if waited := time.Since(start); waited > 2*time.Second {
		t.Fatalf("waited %v, want about 50ms", waited)
	}
}
