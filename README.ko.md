# pgidem

[English](README.md)

PostgreSQL 기반의 Go API용 트랜잭셔널 멱등성 키(Idempotency Key) 라이브러리입니다.

클라이언트가 결제 등 두 번 실행되면 안 되는 요청에 멱등성 키를 첨부하고,
재시도 시 동일한 키를 재사용하면 `pgidem`은 요청을 **단 한 번만 실행**하고
**비즈니스 로직과 같은 트랜잭션 내에 응답을 저장**한 뒤 모든 재시도에 동일한 응답을 재전송합니다.

> 상태: v1 이전(v0.x). 마이너 릴리스에서도 API가 바뀔 수 있습니다. [CHANGELOG](CHANGELOG.md)를 보세요.

## 주요 기능

- **트랜잭셔널 보장**: PostgreSQL 트랜잭션 내부에서 키 선점(claim)과 응답 저장을 원자적으로 처리합니다 (`pgx/v5`용 `pgxidem`, `database/sql`용 `sqlidem`).
- **요청 지문(Fingerprint) 검증**: 메서드, 경로, 본문에 대한 HMAC-SHA256 검증을 수행합니다 (`Secret` 및 무중단 키 로테이션용 `AcceptedSecrets` 지원).
- **프레임워크 비의존 코어**:
  - `httpidem`: `net/http` 미들웨어
  - `fiberidem`: Fiber v2 미들웨어 (코어 의존성을 없애기 위해 별도 Go 모듈로 분리)
  - `fiberv3idem`: Fiber v3 미들웨어 (별도 Go 모듈)
  - 핸들러는 미들웨어의 트랜잭션(`TxFromContext`)으로 쓰기 작업을 하며, 5xx 응답은 롤백되고 저장되지 않습니다
- **운영 안정성**:
  - `MaxResponseBytes`: 저장할 응답 본문 크기 제한
  - `Hooks` (`OnHit`, `OnMiss`, `OnConflict`, `OnInProgress`, `OnRetry`, `OnCleanup`): 메트릭/로깅 연동
  - `Cleanup`, `RunCleanup`, `RunCleanupWithJitter`: 만료된 키 백그라운드 정리
  - `Inspect`: 키 상태 읽기 전용 조회
  - `Response.Headers`: 응답 헤더 저장 및 재전송
- **내용 기반 중복 방지**: `Key.Dedup`을 두면 새 키(또는 키 없이)로 온 연타·재전송도 짧은 시간 안에 같은 내용이면 반복으로 잡습니다

## 설치

```sh
go get github.com/Gliese436/pgidem
```

Fiber 미들웨어(코어가 Fiber에 의존하지 않도록 별도 모듈):

```sh
go get github.com/Gliese436/pgidem/fiberidem   # Fiber v2
go get github.com/Gliese436/pgidem/fiberv3idem # Fiber v3
```

Go 1.25+ 및 PostgreSQL 15+ 환경이 필요합니다.

## 빠른 시작

### 1. 테이블 생성

```go
ddl, _ := schema.SQL("pgidem_keys") // Citus 환경은 schema.DistributedSQL 사용
```

pgidem은 테이블을 직접 만들거나 바꾸지 않습니다. DDL을 애플리케이션의
마이그레이션에 넣으세요. 테이블을 자기 스키마에 두는 애플리케이션은 스키마를
붙인 이름(`schema.SQL("app.idempotency_keys")`)을 쓰면 되고, NULL을 허용하거나
기본값이 있는 컬럼은 더해도 됩니다. 시작할 때 `store.Check`로 구조를 확인하세요.

### 2. 코어 `Store` 사용 (`pgx/v5`)

```go
store, err := pgidem.New(pgidem.Config{
	Secret:           secret,               // 32바이트 이상 랜덤 키 (모든 인스턴스 공유)
	LockTimeout:      5 * time.Millisecond, // 선택: 동시 중복 요청 빠르게 실패 처리
	MaxResponseBytes: 1 << 20,              // 선택: 응답 최대 1 MiB 제한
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
	// ErrConflict, ErrInProgress, ErrRetry 등(아래 "에러" 참고),
	// 또는 fn이 돌려준 에러 그대로
	return err
}

if err := tx.Commit(ctx); err != nil {
	return err
}
```

### 3. HTTP 미들웨어 (`httpidem` / `fiberidem`)

미들웨어가 트랜잭션을 열고, 핸들러를 실행한 뒤 커밋합니다. 핸들러는
`TxFromContext`로 그 트랜잭션을 받아 쓰기 작업을 하므로, 핸들러의 작업은 키와
저장된 응답과 함께 커밋됩니다:

```go
tx, ok := httpidem.TxFromContext(r.Context()) // 키가 없는 요청이면 ok는 false
```

핸들러 에러(Fiber)나 5xx 응답은 트랜잭션을 롤백하고 아무것도 저장하지 않으므로,
같은 키로 재시도하면 핸들러가 다시 실행됩니다. 4xx를 포함한 나머지 응답은
저장되어 재생됩니다.

두 옵션으로 이 동작을 바꿀 수 있습니다.

- `Required: true`: 키가 없는 요청을 통과시키지 않고 400(`ErrInvalidKey`를 감싼 에러)으로 답합니다.
- `Keep`: 저장할 상태 코드를 고릅니다. `func(s int) bool { return s < 400 }`이면 성공만
  재생합니다. 4xx는 응답은 보내지만 롤백되므로 재시도하면 다시 실행됩니다.

재생할 때는 핸들러를 실행하지 않으므로 핸들러 안의 검사(권한 등)는 반복되지 않습니다.
재시도도 그 검사를 다시 거쳐야 한다면 미들웨어 앞에 두세요.

- `net/http`: [`examples/nethttp`](examples/nethttp/README.ko.md)
- `gofiber/fiber/v2`: [`examples/fiber`](examples/fiber/README.ko.md)

### 4. 자체 요청 파이프라인 안에서 쓰기

요청마다 트랜잭션을 이미 여는 애플리케이션은 미들웨어 없이 그 트랜잭션으로
`Do`를 부르면 됩니다(`pgx.Tx`나 `database/sql` 트랜잭션 아래의 `*pgx.Conn`은
`pgxidem.Wrap(tx)`, `*sql.Tx`는 `sqlidem.Wrap(tx)`).

1. 같은 트랜잭션에서 호출자의 현재 권한(세션, 멤버십, 역할)을 먼저 확인합니다.
   재시도도 저장된 응답을 받기 전에 이 검사를 다시 거칩니다.
2. `Do`를 부릅니다. `Subject`는 사용자, `Scope`는 경로, `Request`는 검증한 입력의
   정규화 표현입니다. 같은 키로 다른 scope나 입력을 보내면 `ErrConflict`입니다.
3. `fn` 안에서 최초 실행에만 필요한 조건(만료, 주문 상태, 쿠폰 상태 등)을 확인하고
   씁니다. 재생에서는 `fn`이 실행되지 않으므로 이 조건을 다시 적용하지 않습니다.
   `fn`이 에러를 돌려주면 그대로 돌아오고 아무것도 저장하지 않습니다.
4. 커밋합니다.

[`pgxidem`](pgxidem/example_test.go)의 `Example_ownTransaction`을 보세요.
`Config.LockTimeout`을 두지 않으면 `Do`는 `lock_timeout`을 건드리지 않으므로,
트랜잭션의 `SET LOCAL lock_timeout`이 동시 중복 요청의 대기 시간도 제한합니다.

### 에러

| 에러 | 뜻 | 보통의 HTTP 응답 |
|---|---|---|
| `ErrConflict` | 다른 scope나 요청에 키를 다시 씀 | 409 (또는 422) |
| `ErrInvalidKey` | 비었거나 너무 길거나 형식이 틀린 subject, 키, scope | 400 |
| `ErrInProgress` | 다른 요청이 잠금 제한 시간이 지나도록 키를 잡고 있음 | 409 또는 503 + Retry-After |
| `ErrRetry` | 직렬화 실패나 교착. 아무것도 실행되지 않음 | 503 + Retry-After |
| `ErrNotPrimary` | 쓰기를 받지 않는 데이터베이스 | 503 |
| `ErrResponseTooLarge` | `Config.MaxResponseBytes`를 넘는 응답 | 500 |

드라이버 에러는 `errors.As`로 그대로 꺼낼 수 있습니다. 잠금 제한 시간으로 생긴
`ErrInProgress`도 SQLSTATE 55P03의 `*pgconn.PgError`를 감싸고 있습니다.

### 5. 백그라운드 정리 및 상태 조회

```go
// 인스턴스 간 부하 분산을 위해 Jitter를 포함한 주기적 정리
go store.RunCleanupWithJitter(ctx, pgxidem.Wrap(pool), time.Minute, 10*time.Second, 1000, func(err error) {
	log.Printf("pgidem cleanup error: %v", err)
})

// 읽기 전용 키 상태 조회
status, err := store.Inspect(ctx, pgxidem.Wrap(pool), userID, keyVal)
```

### 6. 새 키로 온 반복 요청 (`Dedup`)

키는 같은 키를 다시 보내는 재시도만 잡습니다. 누를 때마다 새 키를 만드는 클라이언트라면 연타나 자동 재전송이 새 요청처럼 보입니다.
`Key.Dedup`을 두면 같은 주체가 같은 scope에 같은 내용을 `Window` 안에 다시 보낸 요청도 반복으로 봅니다.

```go
res, err := store.Do(ctx, pgxidem.Wrap(tx), pgidem.Key{
	Subject: userID,
	Value:   r.Header.Get("Idempotency-Key"), // Dedup이 있으면 비워도 됩니다
	Scope:   "messages.create",
	Request: canonicalBody,
	Dedup:   &pgidem.Dedup{Content: normalizedText, Window: 3 * time.Second},
}, createMessage)
// res.Duplicate: 같은 내용의 앞선 요청이 남긴 응답입니다.
```

반복 요청은 같은 키의 재시도처럼 첫 요청을 기다렸다가 그 응답을 재생하고, 자기 키에도 그 응답을 저장합니다.
`Window`는 첫 응답을 저장한 시각부터 셉니다. 키를 먼저 확인하므로, 완료된 키의 재시도는 아무리 늦어도 키로 재생합니다.
`Dedup`은 `Do`에서만 쓸 수 있습니다. 내용은 HMAC을 키로 한 행으로 남고, `Window`가 지나면 만료되어 `Cleanup`이 지웁니다.
Secret을 교체하면 직전 `Window` 동안의 반복은 잊습니다.

## 문서

- [설계 문서](docs/design.ko.md) ([English](docs/design.md))
- [운영 가이드](docs/operations.ko.md) ([English](docs/operations.md))
- [시나리오](docs/scenarios.ko.md) ([English](docs/scenarios.md))
- [net/http 예제](examples/nethttp/README.ko.md) ([English](examples/nethttp/README.md))
- [Fiber v2 예제](examples/fiber/README.ko.md) ([English](examples/fiber/README.md))
- [스키마 마이그레이션](schema/README.ko.md) ([English](schema/README.md))
- [변경 기록](CHANGELOG.md)
