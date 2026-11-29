// Package store builds the SQL statements pgidem runs against its table.
// It only produces strings; executing them is the caller's job.
package store

import (
	"errors"
	"strings"
)

// Statements holds the SQL for one configured table.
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
}

// New returns the statements for table, which may be schema-qualified ("app.idempotency_keys").
func New(table string) (Statements, error) {
	t, err := QuoteTable(table)
	if err != nil {
		return Statements{}, err
	}
	return Statements{
		Claim: `INSERT INTO ` + t + ` AS k (subject, key, request_hash, expires_at)
VALUES ($1, $2, $3, clock_timestamp() + $4::bigint * interval '1 millisecond')
ON CONFLICT (subject, key) DO UPDATE
SET request_hash = excluded.request_hash, status = NULL, response = NULL,
    created_at = clock_timestamp(), expires_at = excluded.expires_at
WHERE k.expires_at <= clock_timestamp()
RETURNING request_hash, status, response`,

		Load: `SELECT request_hash, status, response FROM ` + t + `
WHERE subject = $1 AND key = $2`,

		Save: `UPDATE ` + t + ` SET status = $3, response = $4,
    expires_at = clock_timestamp() + $5::bigint * interval '1 millisecond'
WHERE subject = $1 AND key = $2`,

		Cleanup: `DELETE FROM ` + t + ` WHERE (subject, key) IN (
SELECT subject, key FROM ` + t + `
WHERE expires_at <= clock_timestamp()
ORDER BY expires_at LIMIT $1
FOR UPDATE SKIP LOCKED)`,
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
