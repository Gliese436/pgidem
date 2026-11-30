# pgidem design

[한국어](design.ko.md) · [Scenarios](scenarios.md)

This document explains how pgidem keeps a request from running twice, and
which PostgreSQL behaviors it relies on. The README covers usage; this is for
reviewing or changing the implementation.

## Transaction model

pgidem never opens a transaction. The caller begins one, passes it to `Do`,
and commits or rolls back afterwards. Inside that transaction `Do` writes a
row for the key, runs the operation, and stores its response in the same row.

That gives the main guarantee without any coordination of its own: the key,
the response and the operation's writes commit together or not at all.

- Commit: a retry finds the completed row and replays the response.
- Rollback: the row disappears with the work, so a retry runs again.

Everything else (concurrent duplicates, crashes between steps, several
servers) follows from the row's primary key and row locks.

pgidem does not cover side effects outside the database. If the operation
calls a payment API and the transaction then rolls back, the retry calls it
again. Pass the idempotency key on to such APIs, or record the call in the
same transaction and make it from an outbox.

## The table

| Column | Meaning |
|---|---|
| `subject`, `key` | Primary key. Keys are unique per subject (user, account). |
| `request_hash` | Fingerprint of the request the key was first used with. |
| `status`, `response` | `NULL` while in progress; both set once completed. |
| `created_at` | When the key was claimed. |
| `expires_at` | When the key may be reused. Restarted when the response is saved. |

A row is in one of three states:

- **in progress**: inserted by a transaction that has not finished. Only that
  transaction can see it; others wait on its row lock.
- **completed**: `status` and `response` set, `expires_at` in the future.
- **expired**: `expires_at` has passed. The next claim takes it over, and
  `Cleanup` deletes it.

`Check` compares the live table with this layout at startup (#18), because a
missing `(subject, key)` unique index would silently let duplicates run.

## Flow of one call

`Do` is `DoMany` with one key.

1. **Validate** each key, reject more than `MaxKeys`, sort the keys by
   `(subject, key)` and reject duplicates.
2. **`SAVEPOINT pgidem_do`.**
3. If `LockTimeout` is set, set `lock_timeout` for the transaction and
   remember the caller's value.
4. **Claim** every key in sorted order (below).
5. Restore `lock_timeout`.
6. **Compare fingerprints.** Any mismatch is `ErrConflict`.
7. All keys completed: **replay**. None completed: continue. Some completed
   (a different group of keys did them): `ErrConflict`.
8. **Run the operation**, then **save** its responses.
9. **`RELEASE SAVEPOINT`.**

On any error from step 3 on, and when the operation panics, `Do` rolls back
to the savepoint and releases it before returning or letting the panic
continue (#17). That undoes the claim and everything the operation
wrote, even when the operation left the transaction aborted. A caller that
commits by mistake after an error therefore cannot store a half-done
operation. The rollback also restores `lock_timeout`, and it releases the
key's row lock, so a waiting duplicate does not have to wait for the caller's
transaction to end.

The savepoint costs two round trips per successful call. Savepoints only work
inside a transaction, so `Do` on a bare pool fails immediately instead of
behaving wrongly.

## Claiming a key

```sql
INSERT INTO keys AS k (subject, key, request_hash, created_at, expires_at)
VALUES ($1, $2, $3, statement_timestamp(), statement_timestamp() + $4 * interval '1 ms')
ON CONFLICT (subject, key) DO UPDATE
SET request_hash = excluded.request_hash, status = NULL, response = NULL,
    created_at = excluded.created_at, expires_at = excluded.expires_at
WHERE k.expires_at <= excluded.created_at
RETURNING request_hash, status, response
```

The three outcomes:

| Situation | What happens | Rows returned |
|---|---|---|
| New key | Inserted, locked by this transaction | 1 (this request's hash, status `NULL`) |
| Expired key | Taken over: reset to in progress | 1 |
| Unexpired key | Not changed, but **locked** | 0 |

The last row depends on a documented property of `ON CONFLICT DO UPDATE`:
the conflicting row is locked even when the `WHERE` clause leaves it
unchanged. If another transaction holds the row (it is in progress, or it is
being taken over), the statement waits for that transaction first.

When the claim returns no row, a second statement, `Load`, reads the row.
It must be a new statement. Under READ COMMITTED each statement takes a new
snapshot, so `Load` sees the row as committed by the transaction we waited
for. A `SELECT` inside the claim statement would still use the snapshot from
before the wait.

Both statements run up to twice. If the row expires in that instant and
`Cleanup` deletes it between them, `Load` finds nothing and the claim runs
again, inserting a new row.

### Batches

On a regular table, `DoMany` with more than one key claims them with one
statement instead of one per key (#16):

```sql
WITH claimed AS (
  INSERT INTO keys AS k (...)
  SELECT ... FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY AS u(subject, key, hash, ord)
  ORDER BY u.ord
  ON CONFLICT ... DO UPDATE ... WHERE k.expires_at <= excluded.created_at
  RETURNING k.subject, k.key)
SELECT json_agg(...) FROM claimed
```

PostgreSQL inserts the rows in the order the `SELECT` produces them, so the
locks are taken in sorted order as with one statement per key. One more
statement loads the keys that were not claimed, and one `UPDATE ... FROM
unnest(...)` saves all responses.

The `DB` interface has no multi-row query, so these statements return one row
of JSON. Arrays are sent as text array literals rather than Go slices, which
some `database/sql` drivers cannot bind. A key that `Cleanup` removes between
the claim and the load is claimed again in a second statement, out of sorted
order. The rare deadlock this allows is detected by the server and reported
as `ErrRetry`; nothing runs twice.

Single keys and distributed tables use the per-key statements.

## Fingerprints

`request_hash` is `HMAC-SHA256(Secret, "pgidem/fp/v1" || len(scope) || scope || request)`.

- The **scope** separates operations, so the same key and body sent to
  `orders.create` and `coupons.redeem` conflict instead of replaying the
  wrong response. Its length prefix keeps `("ab", "c")` and `("a", "bc")`
  apart.
- The **version** lets the format change later without old and new
  fingerprints comparing equal.
- The **secret** keeps someone who can read the table from confirming
  guesses about the requests behind it.
- Comparison is constant time.

`AcceptedSecrets` lists other secrets whose fingerprints also match, so the
secret can be rotated in three deploys without turning retries into
conflicts (#13). It accepts upcoming secrets as well as old ones, because
during a rolling deploy old instances must accept new fingerprints too.
Stored fingerprints are not rewritten; they expire within one TTL.

## Concurrency

### Duplicates of one key

The second request blocks in its claim on the first request's row lock.

- If the first **commits**, the second's claim finds an unexpired row,
  `Load` reads the response, and the second replays it.
- If the first **rolls back**, its row disappears; the second's claim inserts
  instead and the second runs the operation.

`LockTimeout` bounds that wait. When it expires, the server raises SQLSTATE
55P03 and `Do` returns `ErrInProgress`. A waiting duplicate holds a pooled
connection, so a burst of duplicates can starve requests for other keys; a
`LockTimeout` of a few milliseconds avoids that (#3). Coalescing duplicates
inside the Go process would not help, because the caller already holds a
connection when it calls `Do`.

### Several keys

`DoMany` always locks keys in `(subject, key)` order, so two batches with
overlapping keys cannot deadlock on each other's keys (#8). Locks that the
operation takes on its own rows are outside pgidem's control.

### Isolation levels

pgidem expects READ COMMITTED. Under REPEATABLE READ or SERIALIZABLE the
waiting duplicate cannot see the row committed after its snapshot, and the
claim fails with a serialization error (40001). Nothing ran twice; `Do`
returns `ErrRetry`, and a retry in a new transaction replays the response.
Deadlocks (40P01) are reported the same way.

### Read-only servers

A write on a standby or in a READ ONLY transaction fails with 25006, which
`Do` returns as `ErrNotPrimary`. `Check` reports a standby at startup.

## Expiry and cleanup

A key is remembered for `TTL` after its response is saved, so a slow request
is still remembered for the full TTL once it finishes. An expired row is
taken over by the next claim, so `Cleanup` only reclaims space.

On a regular table `Cleanup` deletes up to `limit` expired rows, oldest
first, and skips rows that are locked with `FOR UPDATE SKIP LOCKED`.

All timestamps come from the database (`statement_timestamp()`), so servers
with skewed clocks agree on expiry.

## Citus

With `schema.DistributedSQL` the table is distributed by `subject`, so every
key of one subject lives on one shard. Citus imposes three constraints, all
found while adding support (#10, #14):

- `ON CONFLICT DO UPDATE` may not call functions that are not IMMUTABLE. The
  claim computes timestamps in `VALUES` and its `DO UPDATE` refers only to
  `excluded.*`. `statement_timestamp()` replaces `clock_timestamp()`, which
  Citus rejects in distributed modifications.
- `FOR UPDATE` in a subquery is not supported. `Cleanup` instead runs
  `DELETE ... WHERE expires_at <= statement_timestamp() AND (subject, key) IN
  (SELECT ... ORDER BY expires_at LIMIT n)`. Citus runs the subquery first, then the
  delete. A row the subquery picked can be taken over by a new request
  before the delete reaches it; the delete then waits for that request and
  checks `expires_at` again, so the new key survives. Without the outer check
  it would be deleted after its request committed, and a retry would run
  again. `Cleanup` cannot skip locked rows here, so a caller bounds the wait
  with a transaction-local `lock_timeout`.
- Batched claims are not used, so that locks are still taken one key at a
  time in sorted order across shards.
- The claim waits on the worker that holds the shard, so `lock_timeout` must
  reach that worker. Citus forwards `SET LOCAL` to the workers of the
  transaction when `citus.propagate_set_commands` is `'local'`, but never a
  `set_config` call. With `Config.Distributed`, `LockTimeout` is therefore
  applied with `SET LOCAL` and that setting, both restored after the claim.

The integration tests run on a regular table and on a Citus distributed table
(#15), in CI on Citus 13 with a coordinator that holds shards and two workers
(`scripts/citus-cluster.sh`), so shards run both locally and on worker
connections.

## Not supported

**Multi-master replication** (BDR, pgEdge/Spock, bidirectional logical
replication). Nodes do not enforce unique constraints across each other in
real time, so two nodes can both accept a key and run the request. Route all
writes of one subject to one node if you must.
