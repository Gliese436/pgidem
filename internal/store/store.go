// Package store builds the SQL statements pgidem runs against its table.
// It only produces strings; executing them is the caller's job.
package store

import (
	"errors"
	"strings"
)

// Statements holds the SQL for one configured table.
//
// Timestamps come from the database clock, so instances with skewed clocks
// agree. statement_timestamp() is used instead of clock_timestamp() because
// Citus rejects volatile functions in distributed modifications.
type Statements struct {
	// Claim inserts a fresh key, or takes over an expired one.
	// Args: subject, key, request_hash, ttl in milliseconds.
	// Returns request_hash, status, response; no row when an unexpired key exists.
	Claim string
	// Load reads an existing key. Args: subject, key.
	Load string
	// Save stores the response of a completed request and restarts its TTL,
	// so a slow request is still remembered for the full TTL after it finishes.
	// Args: subject, key, status, response, ttl in milliseconds.
	Save string
	// Cleanup deletes up to N expired keys, skipping rows that are in use. Args: limit.
	Cleanup string
	// CleanupAll deletes every expired key in one statement, for distributed
	// tables where Cleanup's locking subquery is not supported. No args.
	CleanupAll string
	// Check reports whether the server is a standby and whether the table exists. No args.
	Check string
}

// New returns the statements for table, which may be schema-qualified ("app.idempotency_keys").
func New(table string) (Statements, error) {
	t, err := QuoteTable(table)
	if err != nil {
		return Statements{}, err
	}
	return Statements{
		// The conflict branch refers only to excluded.* values: Citus allows
		// no non-immutable function calls in DO UPDATE.
		Claim: `INSERT INTO ` + t + ` AS k (subject, key, request_hash, created_at, expires_at)
VALUES ($1, $2, $3, statement_timestamp(), statement_timestamp() + $4::bigint * interval '1 millisecond')
ON CONFLICT (subject, key) DO UPDATE
SET request_hash = excluded.request_hash, status = NULL, response = NULL,
    created_at = excluded.created_at, expires_at = excluded.expires_at
WHERE k.expires_at <= excluded.created_at
RETURNING request_hash, status, response`,

		Load: `SELECT request_hash, status, response FROM ` + t + `
WHERE subject = $1 AND key = $2`,

		Save: `UPDATE ` + t + ` SET status = $3, response = $4,
    expires_at = statement_timestamp() + $5::bigint * interval '1 millisecond'
WHERE subject = $1 AND key = $2`,

		Cleanup: `DELETE FROM ` + t + ` WHERE (subject, key) IN (
SELECT subject, key FROM ` + t + `
WHERE expires_at <= statement_timestamp()
ORDER BY expires_at LIMIT $1
FOR UPDATE SKIP LOCKED)`,

		CleanupAll: `DELETE FROM ` + t + ` WHERE expires_at <= statement_timestamp()`,

		Check: `SELECT pg_is_in_recovery(), to_regclass('` + strings.ReplaceAll(t, `'`, `''`) + `') IS NOT NULL`,
	}, nil
}

// QuoteTable quotes a table name of the form "table" or "schema.table".
func QuoteTable(name string) (string, error) {
	parts := strings.Split(name, ".")
	if len(parts) > 2 {
		return "", errors.New("pgidem: table name has too many dots")
	}
	for i, p := range parts {
		if p == "" || strings.ContainsRune(p, 0) {
			return "", errors.New("pgidem: invalid table name")
		}
		parts[i] = `"` + strings.ReplaceAll(p, `"`, `""`) + `"`
	}
	return strings.Join(parts, "."), nil
}
