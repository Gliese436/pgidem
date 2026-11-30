# pgidem

[한국어](README.ko.md)

Transactional idempotency keys for Go APIs, backed by PostgreSQL.

A client attaches an idempotency key to a request that must not run twice,
such as a payment, and reuses the key when it retries. `pgidem` runs the
request once, stores its response **in the same transaction as the work**, and
replays that response to every retry.

> Status: experimental. The API may change before v1.

## Install

```sh
go get github.com/Gliese436/pgidem
```

Requires Go 1.23+ and PostgreSQL 14+.

## Usage

Create the table once, with your migrations:

```go
ddl, _ := schema.SQL("pgidem_keys") // or schema.DistributedSQL for Citus
```

Then wrap each write that must run at most once:

```go
store, err := pgidem.New(pgidem.Config{
	Secret:      secret,               // 32+ random bytes, shared by all instances
	LockTimeout: 2 * time.Second,      // optional: bound waits on in-flight duplicates
})

tx, _ := pool.Begin(ctx)
defer tx.Rollback(ctx)

res, err := store.Do(ctx, pgxidem.Wrap(tx), pgidem.Key{
	Subject: userID,                            // keys are unique per subject
	Value:   r.Header.Get("Idempotency-Key"),
	Scope:   "orders.create",
	Request: canonicalBody,                     // a different body under the same key is a conflict
}, func(ctx context.Context) (pgidem.Response, error) {
	order, err := createOrder(ctx, tx, ...)
	if err != nil {
		return pgidem.Response{}, err           // rolled back: the client may retry
	}
	return pgidem.Response{Status: 201, Body: mustJSON(order)}, nil
})
if err != nil {
	return err
}
if err := tx.Commit(ctx); err != nil {
	return err
}
// res.Replayed reports whether this is a stored response.
```

Use `sqlidem.Wrap(tx)` for `database/sql`; it is tested with pgx/stdlib and
lib/pq.
`DoMany` guards one operation with several keys, such as a batch request.
Run `store.Cleanup` periodically to delete expired keys, and `store.Check`
once at startup: it reports a read-only server, a missing table, or a table
whose columns or `(subject, key)` unique index differ from `schema.SQL`
(`ErrBadSchema`). Extra columns are fine if they are nullable or have a default.

## Guarantees

- **At most once per key.** The key, the response and the work commit or roll
  back together. A failed request leaves no trace, so a retry runs it again.
  `Do` rolls back to a savepoint of its own on any error, so even committing
  by mistake after a failure stores neither the key nor half of the work.
- **Concurrent duplicates wait, then replay.** A second request with the same
  key waits on the first one's row lock, then replays its response, or runs
  itself if the first rolled back.
- **Across processes and servers.** Guarantees come from PostgreSQL's primary
  key and row locks, not from the Go process.
- **No deadlocks between keys** in `DoMany`, which claims keys in a fixed order.
  Locks your operation takes on its own rows are still yours to order.

## Errors

| Error | Meaning | Typical HTTP mapping |
|---|---|---|
| `ErrConflict` | Key reused with a different request (or a different key group in `DoMany`) | 409 or 422 |
| `ErrInvalidKey` | Empty, too long or non-printable key; empty, too long (over 1024 bytes) or invalid UTF-8 subject; duplicate key or more than `MaxKeys` (default 100) keys in `DoMany` | 400 |
| `ErrInProgress` | Another request held the key longer than `LockTimeout` | 409 + `Retry-After` |
| `ErrRetry` | Serialization failure or deadlock; nothing ran twice | retry in a new transaction |
| `ErrNotPrimary` | The database does not accept writes | 503 |

Driver errors stay reachable with `errors.As`. After any error from `Do`,
including your operation's own error, roll back the transaction. `Do` has
already undone its own part by then, so an accidental commit is harmless, but
it would still commit whatever you wrote in the transaction before `Do`.

## Duplicate storms and the connection pool

A waiting duplicate holds its transaction, and so a pooled connection, until
the first request finishes. When more duplicates arrive than the pool has
spare connections, requests for *other* keys wait for the pool too.
Measured on a pool of 10 with one request holding its key for 300 ms
(`BenchmarkDuplicateStorm`, local PostgreSQL 17):

| `LockTimeout` | 5 duplicates | 20 duplicates | 50 duplicates |
|---|---|---|---|
| 0 (wait) | 14 ms | 282 ms | 305 ms |
| 100 ms | 23 ms | 200 ms | 302 ms |
| 1 ms | 9 ms | 12 ms | 30 ms |

p95 latency of 20 requests for other keys started during the storm.

If clients may retry a slow request in bursts, set `LockTimeout` to a few
milliseconds and answer `ErrInProgress` with 409 and `Retry-After`; the retry
then replays the stored response. Without it, keep the pool larger than the
number of duplicates you expect at once. Coalescing duplicates inside the Go
process would not help: the caller already holds a connection when it calls
`Do`.

## Rotating the secret

The request fingerprint is an HMAC keyed by `Config.Secret`, so changing the
secret would turn every retry of a stored key into `ErrConflict`. Rotate in
three deploys with `Config.AcceptedSecrets`, whose fingerprints also match:

1. `Secret: old, AcceptedSecrets: {new}` on every instance.
2. `Secret: new, AcceptedSecrets: {old}`. While this rolls out, instances of
   steps 1 and 2 accept each other's fingerprints.
3. Once `TTL` has passed since step 2 finished, `Secret: new` alone.

Skipping step 1 breaks retries during the rollout of step 2: instances still
on the old secret reject fingerprints made with the new one.

## Supported configurations

| Configuration | Support |
|---|---|
| Single PostgreSQL primary | Supported. |
| Read replicas | `Do` must run on the primary. On a replica or a `READ ONLY` transaction it returns `ErrNotPrimary`; `Check` reports it at startup. |
| `READ COMMITTED` (default) | Supported. |
| `REPEATABLE READ`, `SERIALIZABLE` | Safe, but a waiting duplicate gets `ErrRetry` instead of a replay. Retry in a new transaction. |
| Citus | Supported with `schema.DistributedSQL` and `Config.Distributed`, tested with Citus 13 on a coordinator and two workers. The table is sharded by `subject`. `Cleanup` honors `limit` but cannot skip rows locked by in-flight requests, so it may wait for them; give it a transaction with a short `lock_timeout` (and `citus.propagate_set_commands = 'local'` on multi-node clusters) to bound the wait. |
| Multi-master (BDR, pgEdge/Spock, bidirectional logical replication) | **Not supported.** Nodes do not share unique constraints in real time, so two nodes can accept the same key and both run the request. If you must, route every write for a subject to the same node. |

## Documentation

- [Design](docs/design.md): how the guarantees are implemented, and which
  PostgreSQL behaviors they rely on.
- [Scenarios](docs/scenarios.md): the ways a request can arrive twice, and the
  tests for each.

## Testing

```sh
docker run -d --rm --name pgidem-test -e POSTGRES_PASSWORD=pw -p 55432:5432 postgres:17-alpine
PGIDEM_TEST_DATABASE_URL='postgres://postgres:pw@127.0.0.1:55432/postgres?sslmode=disable' go test ./...
```

To run the integration tests on Citus as well, start a cluster and set
`PGIDEM_TEST_CITUS_URL` to the URL it prints; each test then runs as a
`postgres` and a `citus` subtest:

```sh
scripts/citus-cluster.sh up      # coordinator + 2 workers in Docker
PGIDEM_TEST_CITUS_URL='postgres://postgres@127.0.0.1:55433/postgres?sslmode=disable' go test ./...
scripts/citus-cluster.sh down
```
