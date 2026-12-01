# Fiber v2 Example (`fiberidem`)

[한국어](README.ko.md)

A minimal Fiber v2 server using `fiberidem` + `pgxidem`.

## Run

```sh
export DATABASE_URL="postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"
cd examples/fiber
go run .
```

## Test Idempotency

1. First request (executes handler, returns `201 Created`):

```sh
curl -i -X POST http://localhost:8080/payments \
  -H "Idempotency-Key: pay-123" \
  -H "X-User-ID: user-1" \
  -H "Content-Type: application/json" \
  -d '{"amount":1000}'
```

2. Retry with the same key and body (replays cached response without re-running handler):

```sh
curl -i -X POST http://localhost:8080/payments \
  -H "Idempotency-Key: pay-123" \
  -H "X-User-ID: user-1" \
  -H "Content-Type: application/json" \
  -d '{"amount":1000}'
```

3. Reuse the same key with a different body (returns `409 Conflict`):

```sh
curl -i -X POST http://localhost:8080/payments \
  -H "Idempotency-Key: pay-123" \
  -H "X-User-ID: user-1" \
  -H "Content-Type: application/json" \
  -d '{"amount":2000}'
```
