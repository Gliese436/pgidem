// Package pgtest provides a disposable PostgreSQL schema for integration tests.
//
// Tests are skipped unless PGIDEM_TEST_DATABASE_URL points to a database the
// tests may write to, for example:
//
//	docker run -d --rm --name pgidem-test -e POSTGRES_PASSWORD=pw -p 55432:5432 postgres:18-alpine
//	PGIDEM_TEST_DATABASE_URL='postgres://postgres:pw@127.0.0.1:55432/postgres?sslmode=disable' go test ./...
//
// Include sslmode=disable for a local server: the database/sql tests also
// run through github.com/lib/pq, which requires SSL by default.
//
// Citus tests are skipped unless PGIDEM_TEST_CITUS_URL points to a database
// with the citus extension available. scripts/citus-cluster.sh starts a
// coordinator and two workers, as CI does; a single citusdata/citus
// container also works but runs every shard on the node the tests talk to.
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

// Environment variables holding the test database URLs.
const (
	EnvURL      = "PGIDEM_TEST_DATABASE_URL"
	EnvCitusURL = "PGIDEM_TEST_CITUS_URL"
)

// maxConns is the size of a test's connection pool.
const maxConns = 32

// DB is a connection pool plus a pgidem table in a schema private to one test.
type DB struct {
	Pool  *pgxpool.Pool
	URL   string
	Table string // schema-qualified, ready for pgidem.Config.Table
	// Distributed reports a Citus distributed table, for pgidem.Config.Distributed.
	Distributed bool
}

// New creates a fresh schema with a pgidem table and drops it when t ends.
func New(t testing.TB) *DB {
	t.Helper()
	return create(t, EnvURL, schema.SQL, "")
}

// NewCitus is New for a Citus distributed table.
func NewCitus(t testing.TB) *DB {
	t.Helper()
	db := create(t, EnvCitusURL, schema.DistributedSQL, "CREATE EXTENSION IF NOT EXISTS citus")
	db.Distributed = true
	return db
}

func create(t testing.TB, env string, ddlFor func(string) (string, error), setup string) *DB {
	t.Helper()
	url := os.Getenv(env)
	if url == "" {
		t.Skip(env + " is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatalf("pgtest: connect: %v", err)
	}
	// The default is the number of CPUs. Tests that hold several
	// transactions open at once must not depend on the machine's size.
	cfg.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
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
	ddl, err := ddlFor(table)
	if err != nil {
		t.Fatal(err)
	}
	if setup != "" {
		if _, err := pool.Exec(ctx, setup); err != nil {
			t.Fatalf("pgtest: setup: %v", err)
		}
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
	// On Citus the waiting backend can be on a worker, where only the
	// cluster-wide view sees it.
	view := "pg_stat_activity"
	if d.Distributed {
		view = "citus_stat_activity"
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var waiting bool
		err := d.Pool.QueryRow(context.Background(), `SELECT EXISTS (
			SELECT FROM `+view+`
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
