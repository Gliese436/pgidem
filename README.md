# pgidem

[한국어](README.ko.md)

Transactional idempotency keys for Go APIs, backed by PostgreSQL.

A client attaches an idempotency key to a request that must not run twice,
such as a payment, and reuses the key when it retries. `pgidem` runs the
request once, stores its response **in the same transaction as the work**, and
replays that response to every retry.

> Status: experimental. The API may change before v1.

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

For Fiber v2 middleware:

```sh
go get github.com/Gliese436/pgidem/fiberidem
```

Requires Go 1.25+ and PostgreSQL 15+.

## Quick Start

### 1. Create the table

```go
ddl, _ := schema.SQL("pgidem_keys") // or schema.DistributedSQL for Citus
```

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
	// ErrConflict (409), ErrInProgress (409/423), ErrResponseTooLarge, ...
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

- `net/http`: see [`examples/nethttp`](examples/nethttp/README.md)
- `gofiber/fiber/v2`: see [`examples/fiber`](examples/fiber/README.md)

### 4. Background Cleanup & Inspection

```go
// Periodic cleanup with jitter across instances
go store.RunCleanupWithJitter(ctx, pgxidem.Wrap(pool), time.Minute, 10*time.Second, 1000, func(err error) {
	log.Printf("pgidem cleanup error: %v", err)
})

// Read-only key inspection
status, err := store.Inspect(ctx, pgxidem.Wrap(pool), userID, keyVal)
```

### 5. Repeats under a new key (`Dedup`)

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
