// Package pgtest provides a disposable PostgreSQL schema for integration tests.
//
// Tests are skipped unless PGIDEM_TEST_DATABASE_URL points to a database the
// tests may write to, for example:
//
//	docker run -d --rm --name pgidem-test -e POSTGRES_PASSWORD=pw -p 55432:5432 postgres:17-alpine
//	PGIDEM_TEST_DATABASE_URL=postgres://postgres:pw@127.0.0.1:55432/postgres go test ./...
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"github.com/Gliese436/pgidem/schema"
	"github.com/jackc/pgx/v5/pgxpool"
)

// EnvURL names the environment variable holding the test database URL.
const EnvURL = "PGIDEM_TEST_DATABASE_URL"

// DB is a connection pool plus a pgidem table in a schema private to one test.
type DB struct {
	Pool  *pgxpool.Pool
	URL   string
	Table string // schema-qualified, ready for pgidem.Config.Table
}

// New creates a fresh schema with a pgidem table and drops it when t ends.
func New(t testing.TB) *DB {
	t.Helper()
	url := os.Getenv(EnvURL)
	if url == "" {
		t.Skip(EnvURL + " is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("pgtest: connect: %v", err)
	}
	t.Cleanup(pool.Close)

	var suffix [6]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	name := "pgidem_test_" + hex.EncodeToString(suffix[:])
	table := name + ".keys"
	ddl, err := schema.SQL(table)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE SCHEMA "`+name+`"`); err != nil {
		t.Fatalf("pgtest: create schema: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := pool.Exec(ctx, `DROP SCHEMA "`+name+`" CASCADE`); err != nil {
			t.Errorf("pgtest: drop schema: %v", err)
		}
	})
	if _, err := pool.Exec(ctx, ddl); err != nil {
		t.Fatalf("pgtest: create table: %v", err)
	}
	return &DB{Pool: pool, URL: url, Table: table}
}

// WaitForLock blocks until some backend is waiting on a lock, or fails t
// after a timeout. Use it to make sure a concurrent request is really queued
// behind another before letting the first one finish.
func (d *DB) WaitForLock(t testing.TB) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var waiting bool
		err := d.Pool.QueryRow(context.Background(), `SELECT EXISTS (
			SELECT FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waiting)
		if err != nil {
			t.Fatalf("pgtest: pg_stat_activity: %v", err)
		}
		if waiting {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("pgtest: no backend started waiting on a lock")
}
