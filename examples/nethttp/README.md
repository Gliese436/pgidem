# net/http Example (`httpidem`)

[한국어](README.ko.md)

A minimal `net/http` server using `httpidem` + `pgxidem`.

## Run

```sh
export DATABASE_URL="postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"
go run ./examples/nethttp
```

## Test Idempotency

1. First request (executes handler, returns `201 Created`):

```sh
curl -i -X POST http://localhost:8080/payments \
  -H "Idempotency-Key: pay-123" \
  -H "X-User-ID: user-1" \
  -d '{"amount":1000}'
```

2. Retry with the same key and body (replays cached response without re-running handler):

```sh
curl -i -X POST http://localhost:8080/payments \
  -H "Idempotency-Key: pay-123" \
  -H "X-User-ID: user-1" \
  -d '{"amount":1000}'
```

3. Reuse the same key with a different body (returns `409 Conflict`):

```sh
curl -i -X POST http://localhost:8080/payments \
  -H "Idempotency-Key: pay-123" \
  -H "X-User-ID: user-1" \
  -d '{"amount":2000}'
```
