# pgidem

[English](README.md)

PostgreSQL 트랜잭션 안에서 API 요청의 중복 실행을 막고 첫 응답을 재생하는 Go 라이브러리입니다.

결제처럼 두 번 실행되면 안 되는 요청에 클라이언트가 멱등 키를 붙이고, 재시도할 때 같은 키를 다시 보냅니다.
`pgidem`은 요청을 한 번만 실행하고, 그 응답을 **실제 작업과 같은 트랜잭션에** 저장한 뒤, 이후 재시도에는 저장된 응답을 돌려줍니다.

> 상태: 실험 단계입니다. v1 전까지 API가 바뀔 수 있습니다.

## 설치

```sh
go get github.com/Gliese436/pgidem
```

Go 1.23 이상, PostgreSQL 14 이상이 필요합니다.

## 사용법

마이그레이션에 테이블을 한 번 추가합니다.

```go
ddl, _ := schema.SQL("pgidem_keys") // Citus라면 schema.DistributedSQL
```

한 번만 실행돼야 하는 쓰기를 감쌉니다.

```go
store, err := pgidem.New(pgidem.Config{
	Secret:      secret,               // 32바이트 이상 난수, 모든 인스턴스가 공유
	LockTimeout: 5 * time.Millisecond, // 선택: 진행 중인 중복 요청은 기다리지 않고 바로 실패
})

tx, _ := pool.Begin(ctx)
defer tx.Rollback(ctx)

res, err := store.Do(ctx, pgxidem.Wrap(tx), pgidem.Key{
	Subject: userID,                            // 키는 주체(사용자)별로 구분됩니다
	Value:   r.Header.Get("Idempotency-Key"),
	Scope:   "orders.create",
	Request: canonicalBody,                     // 같은 키에 다른 본문이면 충돌입니다
}, func(ctx context.Context) (pgidem.Response, error) {
	order, err := createOrder(ctx, tx, ...)
	if err != nil {
		return pgidem.Response{}, err           // 롤백되므로 클라이언트가 다시 시도할 수 있습니다
	}
	return pgidem.Response{Status: 201, Body: mustJSON(order)}, nil
})
if err != nil {
	return err
}
if err := tx.Commit(ctx); err != nil {
	return err
}
// res.Replayed가 true이면 저장된 응답입니다.
```

`database/sql`을 쓰면 `sqlidem.Wrap(tx)`를 사용합니다. pgx/stdlib와 lib/pq로 테스트했습니다.
배치 요청처럼 작업 하나를 키 여러 개로 보호하려면 `DoMany`를 씁니다.
만료된 키는 `store.Cleanup`을 주기적으로 실행해 지우고, 시작할 때 `store.Check`로 설정을 한 번 확인합니다.
`Check`는 쓰기를 받지 않는 서버, 테이블 없음, 그리고 컬럼이나 `(subject, key)` 유니크 인덱스가 `schema.SQL`과 다른 테이블(`ErrBadSchema`)을 알려 줍니다.
직접 추가한 컬럼은 NULL을 허용하거나 기본값이 있으면 괜찮습니다.

## 보장

- **키당 최대 한 번 실행.** 키, 응답, 실제 작업이 함께 커밋되거나 함께 롤백됩니다. 실패한 요청은 흔적이 남지 않아 재시도하면 다시 실행됩니다.
  `Do`는 오류가 나면 자신이 잡은 savepoint로 되돌리므로, 실패 뒤 실수로 커밋해도 키나 작업의 일부가 남지 않습니다.
- **동시 중복 요청은 기다렸다가 재생.** 같은 키의 두 번째 요청은 첫 요청의 행 잠금을 기다린 뒤 그 응답을 재생합니다. 첫 요청이 롤백되면 자신이 실행합니다.
- **프로세스와 서버를 넘어서 유지.** 보장은 Go 프로세스가 아니라 PostgreSQL의 기본 키와 행 잠금에서 나옵니다.
- **`DoMany`의 키끼리는 교착이 없음.** 키를 항상 정해진 순서로 잡습니다. 작업 안에서 잠그는 도메인 행의 순서는 사용하는 쪽이 정해야 합니다.

## 오류

| 오류 | 의미 | 일반적인 HTTP 매핑 |
|---|---|---|
| `ErrConflict` | 같은 키를 다른 요청에 재사용함 (`DoMany`에서는 다른 키 묶음) | 409 또는 422 |
| `ErrInvalidKey` | 비었거나 너무 길거나 출력할 수 없는 문자가 있는 키, 비었거나 너무 길거나(1024바이트 초과) UTF-8이 아닌 subject, `DoMany`의 중복 키 또는 `MaxKeys`(기본 100개) 초과 | 400 |
| `ErrInProgress` | 다른 요청이 `LockTimeout`보다 오래 키를 잡고 있음 | 409 + `Retry-After` |
| `ErrRetry` | 직렬화 실패 또는 교착. 중복 실행은 없었음 | 새 트랜잭션으로 재시도 |
| `ErrNotPrimary` | 데이터베이스가 쓰기를 받지 않음 | 503 |

드라이버 오류는 `errors.As`로 그대로 꺼낼 수 있습니다. 작업 함수의 오류를 포함해 `Do`가 오류를 돌려주면 트랜잭션을 롤백하세요.
그 시점에 `Do`는 자기 몫을 이미 되돌렸으므로 실수로 커밋해도 중복 실행 방지는 깨지지 않습니다. 다만 `Do` 전에 같은 트랜잭션에서 쓴 내용은 커밋됩니다.

## 중복 요청 폭주와 커넥션 풀

기다리는 중복 요청은 첫 요청이 끝날 때까지 트랜잭션을 쥐고 있습니다. 즉 풀의 커넥션 하나를 계속 붙잡습니다.
풀에 남은 커넥션보다 중복 요청이 많아지면 *다른* 키의 요청도 커넥션을 기다리게 됩니다.
풀 크기 10에서 한 요청이 키를 300ms 쥐고 있을 때의 측정값입니다(`BenchmarkDuplicateStorm`, 로컬 PostgreSQL 17).

| `LockTimeout` | 중복 5개 | 중복 20개 | 중복 50개 |
|---|---|---|---|
| 0 (기다림) | 14ms | 282ms | 305ms |
| 100ms | 23ms | 200ms | 302ms |
| 1ms | 9ms | 12ms | 30ms |

폭주 중에 시작한 다른 키 요청 20개의 p95 지연입니다.

클라이언트가 느린 요청을 연달아 재시도할 수 있다면 `LockTimeout`을 수 ms로 두고, `ErrInProgress`를 409와 `Retry-After`로 응답하세요. 재시도는 저장된 응답을 재생합니다.
그렇지 않다면 동시에 올 수 있는 중복 요청 수보다 풀을 크게 잡아야 합니다.
Go 프로세스 안에서 중복 요청을 합치는 방식(singleflight)은 도움이 되지 않습니다. `Do`를 부를 때 호출자가 이미 커넥션을 쥐고 있기 때문입니다.

## Secret 교체

요청 지문은 `Config.Secret`을 키로 쓰는 HMAC이라서, Secret을 그냥 바꾸면 저장된 키의 재시도가 모두 `ErrConflict`가 됩니다.
`Config.AcceptedSecrets`에 넣은 Secret으로 만든 지문도 일치로 보므로, 이를 이용해 세 번에 나눠 배포합니다.

1. 모든 인스턴스에 `Secret: 옛 값, AcceptedSecrets: {새 값}`
2. `Secret: 새 값, AcceptedSecrets: {옛 값}`. 배포 중에는 1단계와 2단계 인스턴스가 서로의 지문을 받아들입니다.
3. 2단계가 끝나고 `TTL`이 지나면 `Secret: 새 값`만 남깁니다.

1단계를 건너뛰면 2단계 배포 중에 문제가 생깁니다. 아직 옛 Secret만 아는 인스턴스가 새 Secret으로 만든 지문을 거부합니다.

## 지원 구성

| 구성 | 지원 여부 |
|---|---|
| 단일 PostgreSQL primary | 지원합니다. |
| 읽기 복제본 | `Do`는 primary에서 실행해야 합니다. 복제본이나 `READ ONLY` 트랜잭션에서는 `ErrNotPrimary`를 돌려주고, `Check`로 시작 시점에 확인할 수 있습니다. |
| `READ COMMITTED` (기본값) | 지원합니다. |
| `REPEATABLE READ`, `SERIALIZABLE` | 안전하지만, 기다리던 중복 요청은 재생 대신 `ErrRetry`를 받습니다. 새 트랜잭션으로 재시도하세요. |
| Citus | `schema.DistributedSQL`과 `Config.Distributed`로 지원합니다. Citus 13 코디네이터 1개와 워커 2개로 테스트했습니다. 테이블은 `subject`로 분산됩니다. `Cleanup`은 `limit`을 지키지만, 진행 중인 요청이 잠근 행을 건너뛰지 못해 그 요청을 기다릴 수 있습니다. 대기 시간을 제한하려면 짧은 `lock_timeout`을 건 트랜잭션으로 호출하세요. 멀티 노드 클러스터라면 `citus.propagate_set_commands = 'local'`도 함께 겁니다. |
| 멀티 마스터 (BDR, pgEdge/Spock, 양방향 논리 복제) | **지원하지 않습니다.** 노드끼리 유니크 제약을 실시간으로 공유하지 않아서, 두 노드가 같은 키를 받으면 둘 다 실행할 수 있습니다. 꼭 써야 한다면 같은 `subject`의 쓰기를 항상 같은 노드로 보내세요. |

## 문서

- [설계](docs/design.ko.md): 보장을 어떻게 구현했고 PostgreSQL의 어떤 동작에 기대는지
- [시나리오](docs/scenarios.ko.md): 요청이 두 번 도착하는 경우와 각각의 테스트

## 테스트

```sh
docker run -d --rm --name pgidem-test -e POSTGRES_PASSWORD=pw -p 55432:5432 postgres:17-alpine
PGIDEM_TEST_DATABASE_URL='postgres://postgres:pw@127.0.0.1:55432/postgres?sslmode=disable' go test ./...
```

Citus에서도 통합 테스트를 돌리려면 클러스터를 띄우고, 스크립트가 출력한 URL을 `PGIDEM_TEST_CITUS_URL`에 지정합니다. 각 테스트는 `postgres`와 `citus` 하위 테스트로 나뉩니다.

```sh
scripts/citus-cluster.sh up      # Docker로 코디네이터 + 워커 2개
PGIDEM_TEST_CITUS_URL='postgres://postgres@127.0.0.1:55433/postgres?sslmode=disable' go test ./...
scripts/citus-cluster.sh down
```
