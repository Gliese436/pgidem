# Changelog

All notable changes to this project are documented here. The project follows
[Semantic Versioning](https://semver.org/); before v1.0.0, a minor release may
change the API.

The core module (`github.com/Gliese436/pgidem`) and the Fiber modules
(`fiberidem`, `fiberv3idem`) are tagged separately: `v0.1.0`,
`fiberidem/v0.1.0`, `fiberv3idem/v0.1.0`.

## [Unreleased]

## [0.1.0]

First release.

### Core (`pgidem`)

- `Store.Do` runs an operation at most once per `(subject, key)` and stores
  its response in the caller's PostgreSQL transaction, so the key, the
  response and the operation's writes commit or roll back together. A retry
  with the same key and request replays the stored status, body and headers;
  the same key with a different scope or request is `ErrConflict`.
- Concurrent duplicates wait on the key's row lock and replay the first
  response, or run if the first rolls back. `Config.LockTimeout` bounds the
  wait (`ErrInProgress`); without it the transaction's own `lock_timeout`
  applies. Serialization failures and deadlocks are `ErrRetry`; driver
  errors stay reachable with `errors.As`.
- `Do` works inside a savepoint: on any error or panic, the claim and the
  operation's writes are undone even if the caller commits by mistake. The
  operation's own error is returned unchanged and nothing is stored.
- `DoMany` guards one operation with several keys, claimed in a fixed order.
- `Key.Dedup` also catches repeats sent under a new key within a window.
- Request fingerprints are HMAC-SHA256 under `Config.Secret`;
  `Config.AcceptedSecrets` allows rotating it.
- `Config.TTL` (default 24h, counted from when the response is saved),
  `Cleanup`, `RunCleanup` and `RunCleanupWithJitter` remove expired keys in
  batches, skipping rows in use. `Inspect` reads a key's state, `Check`
  verifies the table at startup, `Hooks` report hits, misses, conflicts and
  cleanups, `MaxResponseBytes` bounds stored responses.
- Adapters: `pgxidem` (pgx v5: `pgx.Tx`, `*pgx.Conn`, pools) and `sqlidem`
  (`database/sql`, tested with pgx stdlib and lib/pq).
- Citus distributed tables (`schema.DistributedSQL`, `Config.Distributed`).

### Schema (`schema`)

- `schema.SQL(table)` returns the DDL for a table, optionally
  schema-qualified, for the application's own migrations. pgidem never
  creates tables itself.

### Middleware (`httpidem`, `fiberidem`, `fiberv3idem`)

- The middleware opens the transaction, hands it to the handler
  (`TxFromContext`), stores the response and commits. A 5xx response rolls
  back and is not stored. Set-Cookie and hop-by-hop headers are not replayed.
- `Config.Required` rejects a request without a key with 400 instead of
  passing it through.
- `Config.Keep` chooses which statuses are stored and replayed (default:
  below 500); a rejected status is sent but rolled back.
- `Config.OnError`, `Header`, `MaxKeyLength`, and for `httpidem`
  `MaxRequestBytes`.

[Unreleased]: https://github.com/Gliese436/pgidem/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/Gliese436/pgidem/releases/tag/v0.1.0
