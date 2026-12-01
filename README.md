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
- **Operational safety**:
  - `MaxResponseBytes` to bound stored response sizes
  - `Hooks` (`OnHit`, `OnMiss`, `OnConflict`, `OnInProgress`, `OnRetry`, `OnCleanup`) for metrics/logging
  - `Cleanup`, `RunCleanup`, and `RunCleanupWithJitter` for expired key eviction
  - `Inspect` for read-only key status inspection
  - `Response.Headers` persistence and replay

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
	Subject:     userID,
	Value:       r.Header.Get("Idempotency-Key"),
	Fingerprint: pgidem.Fingerprint(r.Method, r.URL.Path, body),
}

res, err := store.Do(ctx, pgxidem.Tx(tx), key, func(ctx context.Context) (pgidem.Response, error) {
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

- `net/http`: see [`examples/nethttp`](examples/nethttp/README.md)
- `gofiber/fiber/v2`: see [`examples/fiber`](examples/fiber/README.md)

### 4. Background Cleanup & Inspection

```go
// Periodic cleanup with jitter across instances
go store.RunCleanupWithJitter(ctx, pgxidem.DB(pool), time.Minute, 10*time.Second, 1000, func(err error) {
	log.Printf("pgidem cleanup error: %v", err)
})

// Read-only key inspection
status, err := store.Inspect(ctx, pgxidem.DB(pool), userID, keyVal)
```

## Documentation

- [Design](docs/design.md) ([한국어](docs/design.ko.md))
- [Operations](docs/operations.md) ([한국어](docs/operations.ko.md))
- [Scenarios](docs/scenarios.md) ([한국어](docs/scenarios.ko.md))
- [net/http Example](examples/nethttp/README.md) ([한국어](examples/nethttp/README.ko.md))
- [Fiber v2 Example](examples/fiber/README.md) ([한국어](examples/fiber/README.ko.md))
