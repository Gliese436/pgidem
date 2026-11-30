# pgidem 설계

[English](design.md) · [시나리오](scenarios.ko.md)

pgidem이 요청의 중복 실행을 어떻게 막는지, 그리고 그 과정에서 PostgreSQL의 어떤 동작에 기대는지 설명합니다.
사용법은 README에 있고, 이 문서는 구현을 검토하거나 고치는 사람을 위한 것입니다.

## 트랜잭션 모델

pgidem은 트랜잭션을 직접 열지 않습니다. 호출자가 트랜잭션을 시작해 `Do`에 넘기고, 끝나면 커밋하거나 롤백합니다.
`Do`는 그 트랜잭션 안에서 키 행을 쓰고, 작업을 실행하고, 응답을 같은 행에 저장합니다.

이것만으로 핵심 보장이 나옵니다. 키, 응답, 작업의 쓰기가 함께 커밋되거나 함께 사라집니다. pgidem이 따로 조율할 것이 없습니다.

- 커밋: 재시도는 완료된 행을 찾아 응답을 재생합니다.
- 롤백: 행이 작업과 함께 사라지므로, 재시도는 다시 실행합니다.

나머지(동시 중복 요청, 단계 사이의 장애, 여러 서버)는 모두 행의 기본 키와 행 잠금에서 따라 나옵니다.

데이터베이스 밖의 부수 효과는 보호하지 않습니다. 작업이 결제 API를 호출한 뒤 트랜잭션이 롤백되면, 재시도는 그 API를 다시 호출합니다.
이런 API에는 멱등 키를 그대로 전달하거나, 호출 기록을 같은 트랜잭션에 남기고 outbox로 실행하세요.

## 테이블

| 컬럼 | 의미 |
|---|---|
| `subject`, `key` | 기본 키. 키는 주체(사용자, 계정)별로 유일합니다. |
| `request_hash` | 이 키를 처음 사용한 요청의 지문 |
| `status`, `response` | 진행 중이면 `NULL`, 완료되면 둘 다 채워짐 |
| `created_at` | 키를 잡은 시각 |
| `expires_at` | 키를 다시 쓸 수 있게 되는 시각. 응답을 저장할 때 다시 계산 |

행은 세 상태 중 하나입니다.

- **진행 중**: 아직 끝나지 않은 트랜잭션이 삽입한 행. 그 트랜잭션만 볼 수 있고, 다른 트랜잭션은 행 잠금을 기다립니다.
- **완료**: `status`와 `response`가 있고 `expires_at`이 아직 지나지 않음
- **만료**: `expires_at`이 지남. 다음 claim이 넘겨받고, `Cleanup`이 지웁니다.

`(subject, key)` 유니크 인덱스가 없으면 중복 실행이 조용히 허용됩니다. 그래서 `Check`가 시작할 때 실제 테이블을 이 구조와 비교합니다(#18).

## 호출 한 번의 흐름

`Do`는 키가 하나인 `DoMany`입니다.

1. 각 키를 **검증**합니다. `MaxKeys`를 넘으면 거부하고, `(subject, key)` 순서로 정렬한 뒤 중복 키를 거부합니다.
2. **`SAVEPOINT pgidem_do`**
3. `LockTimeout`이 설정돼 있으면 트랜잭션의 `lock_timeout`을 바꾸고, 호출자의 원래 값을 기억합니다.
4. 정렬 순서대로 모든 키를 **claim**합니다(아래 참고).
5. `lock_timeout`을 되돌립니다.
6. **지문을 비교**합니다. 하나라도 다르면 `ErrConflict`입니다.
7. 모든 키가 완료 상태면 **재생**합니다. 하나도 완료되지 않았으면 계속합니다. 일부만 완료됐으면(다른 키 묶음이 처리한 것) `ErrConflict`입니다.
8. **작업을 실행**하고 응답을 **저장**합니다.
9. **`RELEASE SAVEPOINT`**

3단계부터 오류가 나거나 작업이 패닉을 내면, `Do`는 savepoint로 되돌리고 해제한 뒤 오류를 돌려주거나 패닉을 그대로 전달합니다(#17).
그러면 claim과 작업의 모든 쓰기가 취소됩니다. 작업이 트랜잭션을 중단시킨 경우에도 마찬가지입니다.
따라서 오류 뒤에 호출자가 실수로 커밋해도, 반쯤 끝난 작업이 저장되지 않습니다.
되돌리면 `lock_timeout`도 원래 값으로 돌아오고 키의 행 잠금도 풀립니다. 그래서 기다리던 중복 요청은 호출자의 트랜잭션이 끝날 때까지 기다리지 않아도 됩니다.

savepoint는 성공한 호출마다 왕복 2번이 듭니다. savepoint는 트랜잭션 안에서만 동작하므로, 트랜잭션 없이 풀에 대고 `Do`를 부르면 잘못 동작하지 않고 바로 실패합니다.

## 키 claim

```sql
INSERT INTO keys AS k (subject, key, request_hash, created_at, expires_at)
VALUES ($1, $2, $3, statement_timestamp(), statement_timestamp() + $4 * interval '1 ms')
ON CONFLICT (subject, key) DO UPDATE
SET request_hash = excluded.request_hash, status = NULL, response = NULL,
    created_at = excluded.created_at, expires_at = excluded.expires_at
WHERE k.expires_at <= excluded.created_at
RETURNING request_hash, status, response
```

결과는 세 가지입니다.

| 상황 | 동작 | 반환 행 |
|---|---|---|
| 새 키 | 삽입, 이 트랜잭션이 잠금 | 1 (이 요청의 지문, status `NULL`) |
| 만료된 키 | 넘겨받아 진행 중 상태로 초기화 | 1 |
| 만료되지 않은 키 | 바꾸지 않지만 **잠금** | 0 |

마지막 줄은 `ON CONFLICT DO UPDATE`의 문서화된 동작에 기댑니다. 충돌한 행은 `WHERE` 때문에 바뀌지 않더라도 잠깁니다.
다른 트랜잭션이 그 행을 쥐고 있으면(진행 중이거나 넘겨받는 중이면) 이 문장은 그 트랜잭션이 끝나기를 먼저 기다립니다.

claim이 행을 돌려주지 않으면 두 번째 문장 `Load`가 행을 읽습니다. 이 문장은 반드시 새 문장이어야 합니다.
READ COMMITTED에서는 문장마다 새 스냅샷을 잡습니다. 그래서 `Load`는 우리가 기다린 트랜잭션이 커밋한 행을 봅니다.
claim 문장 안에서 `SELECT`를 하면 기다리기 전의 스냅샷을 그대로 써서 그 행을 보지 못합니다.

두 문장은 최대 두 번 실행합니다. 두 문장 사이에 행이 막 만료되고 `Cleanup`이 지우면, `Load`는 아무것도 찾지 못합니다. 그러면 claim을 다시 실행해 새 행을 삽입합니다.

### 배치

일반 테이블에서 키가 2개 이상인 `DoMany`는 키마다 문장을 보내지 않고 한 문장으로 claim합니다(#16).

```sql
WITH claimed AS (
  INSERT INTO keys AS k (...)
  SELECT ... FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY AS u(subject, key, hash, ord)
  ORDER BY u.ord
  ON CONFLICT ... DO UPDATE ... WHERE k.expires_at <= excluded.created_at
  RETURNING k.subject, k.key)
SELECT json_agg(...) FROM claimed
```

PostgreSQL은 `SELECT`가 내놓는 순서대로 행을 삽입합니다. 따라서 키마다 문장을 보낼 때와 똑같이 정렬 순서대로 잠금을 잡습니다.
claim되지 않은 키는 문장 하나로 읽고, 응답은 `UPDATE ... FROM unnest(...)` 한 문장으로 모두 저장합니다.

`DB` 인터페이스에는 여러 행을 받는 메서드가 없어서, 이 문장들은 JSON 한 행을 돌려줍니다.
배열 인자는 Go 슬라이스가 아니라 텍스트 배열 리터럴로 보냅니다. 슬라이스를 바인딩하지 못하는 `database/sql` 드라이버가 있기 때문입니다.
claim과 load 사이에 `Cleanup`이 지운 키는 두 번째 문장에서 다시 잡는데, 이때는 정렬 순서를 벗어납니다.
이 때문에 드물게 교착이 생길 수 있지만, 서버가 감지해 `ErrRetry`로 끝나고 중복 실행은 없습니다.

키가 하나이거나 분산 테이블이면 키마다 문장을 보내는 경로를 씁니다.

## 요청 지문

`request_hash`는 `HMAC-SHA256(Secret, "pgidem/fp/v1" || len(scope) || scope || request)`입니다.

- **scope**는 작업을 구분합니다. 같은 키와 본문을 `orders.create`와 `coupons.redeem`에 보내면 엉뚱한 응답을 재생하지 않고 충돌이 납니다. 길이를 앞에 붙여서 `("ab", "c")`와 `("a", "bc")`가 같은 입력이 되지 않게 합니다.
- **버전**은 나중에 형식을 바꿔도 옛 지문과 새 지문이 우연히 같아지지 않게 합니다.
- **Secret**은 테이블을 읽을 수 있는 사람이 요청 내용을 추측해 확인하지 못하게 합니다.
- 비교는 상수 시간으로 합니다.

`AcceptedSecrets`에 넣은 Secret으로 만든 지문도 일치로 봅니다. 그래서 재시도를 충돌로 바꾸지 않고 배포 세 번에 걸쳐 Secret을 교체할 수 있습니다(#13).
롤링 배포 중에는 옛 인스턴스도 새 지문을 받아들여야 하므로, 이 목록에는 이전 Secret뿐 아니라 앞으로 쓸 Secret도 넣습니다.
저장된 지문은 다시 쓰지 않습니다. TTL 한 번이 지나면 모두 만료됩니다.

## 동시성

### 같은 키의 중복 요청

두 번째 요청은 claim에서 첫 요청의 행 잠금을 기다립니다.

- 첫 요청이 **커밋**하면 두 번째 요청의 claim은 만료되지 않은 행을 만나고, `Load`가 응답을 읽어 재생합니다.
- 첫 요청이 **롤백**하면 행이 사라집니다. 두 번째 요청의 claim이 대신 삽입하고 작업을 실행합니다.

`LockTimeout`은 이 대기 시간을 제한합니다. 시간이 지나면 서버가 SQLSTATE 55P03을 내고 `Do`는 `ErrInProgress`를 돌려줍니다.
기다리는 중복 요청은 풀의 커넥션을 하나씩 쥐고 있습니다. 그래서 중복 요청이 몰리면 다른 키의 요청이 커넥션을 받지 못할 수 있습니다. `LockTimeout`을 수 ms로 두면 이를 피할 수 있습니다(#3).
Go 프로세스 안에서 중복 요청을 합쳐도 도움이 되지 않습니다. `Do`를 부를 때 호출자가 이미 커넥션을 쥐고 있기 때문입니다.

### 여러 키

`DoMany`는 키를 항상 `(subject, key)` 순서로 잠급니다. 그래서 키가 겹치는 두 배치가 서로의 키 때문에 교착에 빠지지 않습니다(#8).
작업 안에서 도메인 행에 거는 잠금은 pgidem이 관여하지 않습니다.

### 격리 수준

pgidem은 READ COMMITTED를 전제로 합니다.
REPEATABLE READ나 SERIALIZABLE에서는 기다리던 중복 요청이 자기 스냅샷 이후에 커밋된 행을 볼 수 없어서, claim이 직렬화 오류(40001)로 실패합니다.
중복 실행은 없었습니다. `Do`는 `ErrRetry`를 돌려주고, 새 트랜잭션으로 재시도하면 응답을 재생합니다. 교착(40P01)도 같은 오류로 알려 줍니다.

### 읽기 전용 서버

standby나 READ ONLY 트랜잭션에서 쓰기를 하면 25006으로 실패하고, `Do`는 이를 `ErrNotPrimary`로 돌려줍니다. standby는 `Check`가 시작할 때 알려 줍니다.

## 만료와 정리

키는 응답을 저장한 시점부터 `TTL` 동안 기억합니다. 오래 걸린 요청도 끝난 뒤 TTL 전체 동안 기억됩니다.
만료된 행은 다음 claim이 넘겨받으므로, `Cleanup`은 공간을 회수하는 역할만 합니다.

일반 테이블에서 `Cleanup`은 만료된 행을 오래된 것부터 최대 `limit`개 지웁니다. 잠긴 행은 `FOR UPDATE SKIP LOCKED`로 건너뜁니다.

모든 시각은 데이터베이스에서 가져옵니다(`statement_timestamp()`). 그래서 서버마다 시계가 어긋나 있어도 만료 판단이 같습니다.

## Citus

`schema.DistributedSQL`을 쓰면 테이블이 `subject`로 분산됩니다. 한 주체의 키는 모두 한 샤드에 있습니다.
지원을 추가하면서 Citus의 제약 세 가지를 발견했습니다(#10, #14).

- `ON CONFLICT DO UPDATE`에서 IMMUTABLE이 아닌 함수를 부를 수 없습니다. 그래서 claim은 시각을 `VALUES`에서 계산하고, `DO UPDATE`는 `excluded.*`만 참조합니다. Citus는 분산 수정에서 `clock_timestamp()`를 거부하므로 `statement_timestamp()`를 씁니다.
- 서브쿼리의 `FOR UPDATE`를 지원하지 않습니다. 그래서 `Cleanup`은 `DELETE ... WHERE expires_at <= statement_timestamp() AND (subject, key) IN (SELECT ... ORDER BY expires_at LIMIT n)`을 실행합니다.
  - Citus는 서브쿼리를 먼저 실행한 뒤 DELETE를 실행합니다.
  - 그 사이에 서브쿼리가 고른 행을 새 요청이 넘겨받을 수 있습니다. 이때 DELETE는 그 요청을 기다린 뒤 `expires_at`을 다시 확인하므로 새 키가 살아남습니다.
  - 바깥 조건이 없으면 그 요청이 커밋된 직후 키가 지워지고, 재시도가 다시 실행됩니다.
  - 여기서는 잠긴 행을 건너뛸 수 없으므로, 대기 시간은 호출자가 트랜잭션 단위 `lock_timeout`으로 제한합니다.
- 배치 claim을 쓰지 않습니다. 샤드에 걸쳐서도 키를 하나씩 정렬 순서대로 잠그기 위해서입니다.
- claim은 그 샤드를 가진 워커에서 기다리므로, `lock_timeout`이 그 워커까지 전달돼야 합니다.
  Citus는 `citus.propagate_set_commands`가 `'local'`이면 `SET LOCAL`을 트랜잭션의 워커에 전달하지만, `set_config` 호출은 전달하지 않습니다.
  그래서 `Config.Distributed`일 때 `LockTimeout`은 `SET LOCAL`과 이 설정으로 적용하고, claim이 끝나면 둘 다 되돌립니다.

통합 테스트는 일반 테이블과 Citus 분산 테이블 양쪽에서 실행합니다(#15).
CI에서는 샤드를 가진 코디네이터 1개와 워커 2개로 된 Citus 13 클러스터(`scripts/citus-cluster.sh`)를 씁니다. 그래서 샤드가 로컬에서도, 워커 연결에서도 실행됩니다.

## 지원하지 않는 구성

**멀티 마스터 복제**(BDR, pgEdge/Spock, 양방향 논리 복제)는 지원하지 않습니다. 노드끼리 유니크 제약을 실시간으로 함께 검사하지 않아서, 두 노드가 같은 키를 받으면 둘 다 실행할 수 있습니다.
꼭 써야 한다면 한 주체의 쓰기를 항상 같은 노드로 보내세요.
