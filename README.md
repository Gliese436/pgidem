# pgidem

[한국어](README.ko.md)

Transactional idempotency keys for Go APIs, backed by PostgreSQL.

A client attaches an idempotency key to a request that must not run twice,
such as a payment, and reuses the key when it retries. `pgidem` runs the
request once, stores its response **in the same transaction as the work**, and
replays that response to every retry.

> Status: pre-1.0 (v0.x). Minor releases may still change the API; see [CHANGELOG](CHANGELOG.md).

## Features

- **Transactional guarantees**: Claims the key and saves the response inside your PostgreSQL transaction (`pgxidem` for `pgx/v5`, `sqlidem` for `database/sql`).
- **Request fingerprinting**: HMAC-SHA256 verification of method, path, and body (`Secret` + `AcceptedSecrets` for zero-downtime key rotation).
- **Framework-agnostic core**:
  - `httpidem`: `net/http` middleware
  - `fiberidem`: Fiber v2 middleware (separate Go module so core stays dependency-free)
  - `fiberv3idem`: Fiber v3 middleware (separate Go module)
  - Handlers write through the middleware's transaction (`TxFromContext`); a 5xx response rolls it back and is not stored
- **Operational safety**:
  - `MaxResponseBytes` to bound stored response sizes
  - `Hooks` (`OnHit`, `OnMiss`, `OnConflict`, `OnInProgress`, `OnRetry`, `OnCleanup`) for metrics/logging
  - `Cleanup`, `RunCleanup`, and `RunCleanupWithJitter` for expired key eviction
  - `Inspect` for read-only key status inspection
  - `Response.Headers` persistence and replay
- **Content dedup**: `Key.Dedup` also catches double taps and resends that arrive under a new key (or none) with the same content within a short window

## Install

```sh
go get github.com/Gliese436/pgidem
```

For the Fiber middleware (separate modules, so the core does not depend on Fiber):

```sh
go get github.com/Gliese436/pgidem/fiberidem   # Fiber v2
go get github.com/Gliese436/pgidem/fiberv3idem # Fiber v3
```

Requires Go 1.25+ and PostgreSQL 15+.

## Quick Start

### 1. Create the table

```go
ddl, _ := schema.SQL("pgidem_keys") // or schema.DistributedSQL for Citus
```

pgidem never creates or alters tables itself. Put the DDL in your own
migrations; the name may be schema-qualified (`schema.SQL("app.idempotency_keys")`)
for an application that keeps its tables in its own schema, and you may add
columns that are nullable or have a default. Call `store.Check` at startup to
verify the layout.

### 2. Core `Store` usage (`pgx/v5`)

```go
store, err := pgidem.New(pgidem.Config{
	Secret:           secret,               // 32+ random bytes, shared by all instances
	LockTimeout:      5 * time.Millisecond, // optional: fail fast on in-flight duplicates
	MaxResponseBytes: 1 << 20,              // optional: 1 MiB response cap
})

tx, _ := pool.Begin(ctx)
defer tx.Rollback(ctx)

key := pgidem.Key{
	Subject: userID,
	Value:   r.Header.Get("Idempotency-Key"),
	Scope:   "payments.create",
	Request: body,
}

res, err := store.Do(ctx, pgxidem.Wrap(tx), key, func(ctx context.Context) (pgidem.Response, error) {
	if err := chargeCard(ctx, tx); err != nil {
		return pgidem.Response{}, err
	}
	return pgidem.Response{
		Status: http.StatusCreated,
		Body:   []byte(`{"ok":true}`),
	}, nil
})
if err != nil {
	// ErrConflict, ErrInProgress, ErrRetry, ... (see "Errors" below), or
	// fn's own error unchanged.
	return err
}

if err := tx.Commit(ctx); err != nil {
	return err
}
```

### 3. HTTP Middleware (`httpidem` / `fiberidem`)

The middleware opens the transaction, runs the handler and commits. The
handler gets that transaction with `TxFromContext` and writes through it, so
its work is committed together with the key and the stored response:

```go
tx, ok := httpidem.TxFromContext(r.Context()) // ok is false without a key
```

A handler error (Fiber) or a response with a 5xx status rolls the
transaction back and stores nothing, so a retry of the key runs the handler
again. Other responses, 4xx included, are stored and replayed.

Two options adjust this:

- `Required: true` answers a request without a key with 400 (an error
  wrapping `ErrInvalidKey`) instead of passing it through.
- `Keep` chooses which statuses are stored. `func(s int) bool { return s < 400 }`
  replays only successes: a 4xx is sent but rolled back, so a retry runs again.

A replay does not run the handler, so checks inside it (authorization, for
example) are not repeated. Put them in front of the middleware if a retry
must pass them again.

- `net/http`: see [`examples/nethttp`](examples/nethttp/README.md)
- `gofiber/fiber/v2`: see [`examples/fiber`](examples/fiber/README.md)

### 4. Inside your own request pipeline

An application that already opens a transaction per request does not need
the middleware: call `Do` with that transaction (`pgxidem.Wrap(tx)` for a
`pgx.Tx`, or for the `*pgx.Conn` under a `database/sql` transaction;
`sqlidem.Wrap(tx)` for a `*sql.Tx`).

1. Check the caller's current permissions (session, membership, role) first,
   in the same transaction. A retry passes these checks again before it is
   answered from the stored response.
2. Call `Do`. `Subject` is the user, `Scope` the route, and `Request` the
   canonical form of the validated input: the same key with a different
   scope or input is `ErrConflict`.
3. In `fn`, check the conditions that only the first execution must meet
   (expiry, order state, coupon state, ...) and write. `fn` does not run for
   a replay, so these are not applied to it. If `fn` returns an error, it
   comes back unchanged and nothing is stored.
4. Commit.

See `Example_ownTransaction` in [`pgxidem`](pgxidem/example_test.go).
`Do` leaves `lock_timeout` alone unless `Config.LockTimeout` is set, so a
transaction's own `SET LOCAL lock_timeout` also bounds the wait for a
concurrent duplicate.

### Errors

| Error | Meaning | Usual HTTP answer |
|---|---|---|
| `ErrConflict` | Key reused with a different scope or request | 409 (or 422) |
| `ErrInvalidKey` | Empty, too long or malformed subject, key or scope | 400 |
| `ErrInProgress` | Another request holds the key past the lock timeout | 409 or 503 with Retry-After |
| `ErrRetry` | Serialization failure or deadlock; nothing ran | 503 with Retry-After |
| `ErrNotPrimary` | The database does not accept writes | 503 |
| `ErrResponseTooLarge` | Response over `Config.MaxResponseBytes` | 500 |

Driver errors stay reachable with `errors.As`: `ErrInProgress` from a lock
timeout still wraps the `*pgconn.PgError` with SQLSTATE 55P03.

### 5. Background Cleanup & Inspection

```go
// Periodic cleanup with jitter across instances
go store.RunCleanupWithJitter(ctx, pgxidem.Wrap(pool), time.Minute, 10*time.Second, 1000, func(err error) {
	log.Printf("pgidem cleanup error: %v", err)
})

// Read-only key inspection
status, err := store.Inspect(ctx, pgxidem.Wrap(pool), userID, keyVal)
```

### 6. Repeats under a new key (`Dedup`)

A key only catches retries that reuse it. Some clients make a new key per tap,
so a double tap or an automatic resend looks like a new request. Set
`Key.Dedup` to also treat a request as a repeat when the same subject sent the
same content for the same scope within `Window`:

```go
res, err := store.Do(ctx, pgxidem.Wrap(tx), pgidem.Key{
	Subject: userID,
	Value:   r.Header.Get("Idempotency-Key"), // may be empty with Dedup
	Scope:   "messages.create",
	Request: canonicalBody,
	Dedup:   &pgidem.Dedup{Content: normalizedText, Window: 3 * time.Second},
}, createMessage)
// res.Duplicate: the response of an earlier request with the same content.
```

A repeat waits for the first request like a same-key retry and replays its
response; its own key keeps that response. `Window` counts from when the first
response was saved. The key is checked first, so a retry of a completed key
replays however late it comes. `Dedup` works with `Do` only. The content is
stored as a row keyed by its HMAC, which expires after `Window` and is removed
by `Cleanup`. Rotating the secret forgets the repeats of the last `Window`.

## Documentation

- [Design](docs/design.md) ([한국어](docs/design.ko.md))
- [Operations](docs/operations.md) ([한국어](docs/operations.ko.md))
- [Scenarios](docs/scenarios.md) ([한국어](docs/scenarios.ko.md))
- [net/http Example](examples/nethttp/README.md) ([한국어](examples/nethttp/README.ko.md))
- [Fiber v2 Example](examples/fiber/README.md) ([한국어](examples/fiber/README.ko.md))
- [Schema migrations](schema/README.md) ([한국어](schema/README.ko.md))
- [Changelog](CHANGELOG.md)
