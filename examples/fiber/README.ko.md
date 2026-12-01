# Fiber v2 예제 (`fiberidem`)

[English](README.md)

`fiberidem`과 `pgxidem`을 사용한 최소 Fiber v2 서버 예제입니다.

## 실행

```sh
export DATABASE_URL="postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"
cd examples/fiber
go run .
```

## 멱등성 테스트

1. 최초 요청 (핸들러 실행 후 `201 Created` 반환):

```sh
curl -i -X POST http://localhost:8080/payments \
  -H "Idempotency-Key: pay-123" \
  -H "X-User-ID: user-1" \
  -H "Content-Type: application/json" \
  -d '{"amount":1000}'
```

2. 같은 키와 본문으로 재시도 (핸들러 재실행 없이 저장된 응답 재전송):

```sh
curl -i -X POST http://localhost:8080/payments \
  -H "Idempotency-Key: pay-123" \
  -H "X-User-ID: user-1" \
  -H "Content-Type: application/json" \
  -d '{"amount":1000}'
```

3. 같은 키에 다른 본문으로 요청 (`409 Conflict` 반환):

```sh
curl -i -X POST http://localhost:8080/payments \
  -H "Idempotency-Key: pay-123" \
  -H "X-User-ID: user-1" \
  -H "Content-Type: application/json" \
  -d '{"amount":2000}'
```
