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
	// Returns request_hash, status, response, headers; no row when an
	// unexpired key exists.
	Claim string
	// Load reads an existing key, expired or not. Args: subject, key.
	// Returns the columns of Claim.
	Load string
	// Inspect is Load for unexpired keys only. Args: subject, key.
	Inspect string
	// Save stores the response of a completed request and restarts its TTL,
	// so a slow request is still remembered for the full TTL after it finishes.
	// Args: subject, key, status, response, ttl in milliseconds, headers.
	Save string
	// ClaimMany is Claim for several keys in one statement, for regular
	// (not distributed) tables. Rows are inserted in the order of the input
	// arrays, so locks are taken in that order. An unexpired key is locked
	// but not changed, as with Claim.
	// Args: subjects, keys, request hashes in hex (all TextArray), ttl in ms.
	// Returns one row: a JSON array of [subject, key] for the keys claimed.
	ClaimMany string
	// LoadMany is Load for several keys. Args: subjects, keys (TextArray).
	// Returns one row: a JSON array of objects with s (subject), k (key),
	// h (request hash in hex), st (status), r (response in base64) and
	// hd (headers).
	LoadMany string
	// SaveMany is Save for several keys. Args: subjects, keys, statuses,
	// responses in base64 (all TextArray), ttl in ms, headers as JSON
	// (TextArray; "" for none).
	SaveMany string
	// Cleanup deletes up to N expired keys, skipping rows that are in use. Args: limit.
	Cleanup string
	// CleanupDistributed is Cleanup for Citus distributed tables, which do not
	// support FOR UPDATE in the subquery. Citus runs the subquery first, then
	// deletes the rows it picked. A row picked there can be taken over by a
	// new request before the delete reaches it, so the delete waits for that
	// request and checks expires_at again: a taken-over key is kept.
	// Args: limit.
	CleanupDistributed string
	// Check reports whether the server is a standby, whether the table
	// exists, and what is wrong with its layout ("" when nothing is). No args.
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
SET request_hash = excluded.request_hash, status = NULL, response = NULL, headers = NULL,
    created_at = excluded.created_at, expires_at = excluded.expires_at
WHERE k.expires_at <= excluded.created_at
RETURNING request_hash, status, response, headers`,

		Load: `SELECT request_hash, status, response, headers FROM ` + t + `
WHERE subject = $1 AND key = $2`,

		Inspect: `SELECT request_hash, status, response, headers FROM ` + t + `
WHERE subject = $1 AND key = $2 AND expires_at > statement_timestamp()`,

		Save: `UPDATE ` + t + ` SET status = $3, response = $4,
    expires_at = statement_timestamp() + $5::bigint * interval '1 millisecond',
    headers = $6
WHERE subject = $1 AND key = $2`,

		ClaimMany: `WITH claimed AS (
INSERT INTO ` + t + ` AS k (subject, key, request_hash, created_at, expires_at)
SELECT u.subject, u.key, decode(u.hash, 'hex'),
       statement_timestamp(), statement_timestamp() + $4::bigint * interval '1 millisecond'
FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY AS u(subject, key, hash, ord)
ORDER BY u.ord
ON CONFLICT (subject, key) DO UPDATE
SET request_hash = excluded.request_hash, status = NULL, response = NULL, headers = NULL,
    created_at = excluded.created_at, expires_at = excluded.expires_at
WHERE k.expires_at <= excluded.created_at
RETURNING k.subject, k.key)
SELECT coalesce(json_agg(json_build_array(subject, key)), '[]')::text FROM claimed`,

		LoadMany: `SELECT coalesce(json_agg(json_build_object('s', k.subject, 'k', k.key,
    'h', encode(k.request_hash, 'hex'), 'st', k.status, 'r', encode(k.response, 'base64'), 'hd', k.headers)), '[]')::text
FROM ` + t + ` k JOIN unnest($1::text[], $2::text[]) AS u(subject, key) USING (subject, key)`,

		SaveMany: `UPDATE ` + t + ` AS k SET status = u.status, response = decode(u.response, 'base64'),
    expires_at = statement_timestamp() + $5::bigint * interval '1 millisecond',
    headers = nullif(u.headers, '')::jsonb
FROM unnest($1::text[], $2::text[], $3::int[], $4::text[], $6::text[]) AS u(subject, key, status, response, headers)
WHERE k.subject = u.subject AND k.key = u.key`,

		Cleanup: `DELETE FROM ` + t + ` WHERE (subject, key) IN (
SELECT subject, key FROM ` + t + `
WHERE expires_at <= statement_timestamp()
ORDER BY expires_at LIMIT $1
FOR UPDATE SKIP LOCKED)`,

		CleanupDistributed: `DELETE FROM ` + t + `
WHERE expires_at <= statement_timestamp() AND (subject, key) IN (
SELECT subject, key FROM ` + t + `
WHERE expires_at <= statement_timestamp()
ORDER BY expires_at LIMIT $1)`,

		Check: strings.Replace(checkSQL, "{{table}}", strings.ReplaceAll(t, `'`, `''`), 1),
	}, nil
}

// checkSQL compares the table with the layout pgidem relies on. Columns the
// caller added are allowed unless they would make pgidem's INSERT fail.
//
// The unique index must match what ON CONFLICT (subject, key) can use as an
// arbiter: valid, not deferrable, not partial, exactly these two key columns.
// The CHECK constraint in schema.SQL is not compared, since pgidem always
// writes status and response together.
const checkSQL = `WITH t(oid) AS (SELECT to_regclass('{{table}}')),
want(attname, typ, nullable) AS (VALUES
    ('subject', 'text'::regtype, false), ('key', 'text', false),
    ('request_hash', 'bytea', false), ('status', 'integer', true),
    ('response', 'bytea', true), ('headers', 'jsonb', true),
    ('created_at', 'timestamptz', false), ('expires_at', 'timestamptz', false)),
cols AS (
    SELECT a.attname::text AS attname, a.atttypid::regtype AS typ, a.attnotnull,
           a.atthasdef OR a.attidentity <> '' OR a.attgenerated <> '' AS hasdef
    FROM t JOIN pg_attribute a ON a.attrelid = t.oid
    WHERE a.attnum > 0 AND NOT a.attisdropped),
problems(p) AS (
    SELECT format('column %s is missing', w.attname)
    FROM want w LEFT JOIN cols c USING (attname) WHERE c.attname IS NULL
    UNION ALL
    SELECT format('column %s has type %s, want %s', w.attname, c.typ, w.typ)
    FROM want w JOIN cols c USING (attname) WHERE c.typ <> w.typ
    UNION ALL
    SELECT format('column %s must allow NULL', w.attname)
    FROM want w JOIN cols c USING (attname) WHERE w.nullable AND c.attnotnull
    UNION ALL
    SELECT format('column %s is NOT NULL without a default', c.attname)
    FROM cols c WHERE c.attnotnull AND NOT c.hasdef
      AND c.attname NOT IN (SELECT attname FROM want)
    UNION ALL
    SELECT 'no unique index on (subject, key)' FROM t
    WHERE t.oid IS NOT NULL AND NOT EXISTS (
        SELECT FROM pg_index i
        WHERE i.indrelid = t.oid AND i.indisunique AND i.indisvalid AND i.indimmediate
          AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indnkeyatts = 2
          AND (SELECT array_agg(a.attname::text ORDER BY a.attname) FROM pg_attribute a
               WHERE a.attrelid = t.oid AND a.attnum IN (i.indkey[0], i.indkey[1]))
              = ARRAY['key', 'subject']))
SELECT pg_is_in_recovery(), t.oid IS NOT NULL,
       CASE WHEN t.oid IS NULL THEN '' ELSE coalesce((SELECT string_agg(p, '; ') FROM problems), '') END
FROM t`

// TextArray encodes ss as a PostgreSQL array literal, for a parameter cast
// to text[] or int[]. Sending arrays as text works with every driver,
// including database/sql drivers that cannot bind Go slices.
func TextArray(ss []string) string {
	var b strings.Builder
	b.WriteByte('{')
	for i, s := range ss {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('"')
		for j := 0; j < len(s); j++ {
			if s[j] == '"' || s[j] == '\\' {
				b.WriteByte('\\')
			}
			b.WriteByte(s[j])
		}
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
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
