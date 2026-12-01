# net/http 예제 (`httpidem`)

[English](README.md)

`httpidem`과 `pgxidem`을 사용한 최소 `net/http` 서버 예제입니다.

## 실행

```sh
export DATABASE_URL="postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"
go run ./examples/nethttp
```

## 멱등성 테스트

1. 최초 요청 (핸들러 실행 후 `201 Created` 반환):

```sh
curl -i -X POST http://localhost:8080/payments \
  -H "Idempotency-Key: pay-123" \
  -H "X-User-ID: user-1" \
  -d '{"amount":1000}'
```

2. 같은 키와 본문으로 재시도 (핸들러 재실행 없이 저장된 응답 재전송):

```sh
curl -i -X POST http://localhost:8080/payments \
  -H "Idempotency-Key: pay-123" \
  -H "X-User-ID: user-1" \
  -d '{"amount":1000}'
```

3. 같은 키에 다른 본문으로 요청 (`409 Conflict` 반환):

```sh
curl -i -X POST http://localhost:8080/payments \
  -H "Idempotency-Key: pay-123" \
  -H "X-User-ID: user-1" \
  -d '{"amount":2000}'
```
