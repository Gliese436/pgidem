# 중복 요청 시나리오

[English](scenarios.md) · [설계](design.ko.md)

요청 하나가 서버에 두 번 이상 도착할 수 있는 상황과, 각 상황에서 pgidem의 동작, 그리고 이를 확인하는 테스트를 정리했습니다.
테스트 주석의 번호("Scenario 11")는 이 표를 가리킵니다.

*단위*라고 표시한 것 외에는 `test/integration`의 통합 테스트입니다. 일반 테이블과 Citus 분산 테이블 양쪽에서 실행합니다([설계](design.ko.md#citus) 참고).

| # | 상황 | 기대 동작 | 테스트 |
|---|---|---|---|
| 1 | 요청은 커밋됐지만 응답이 전달되는 중에 사라짐(연결 끊김, 클라이언트 타임아웃). 클라이언트가 재시도함 | 재시도는 저장된 응답을 재생합니다. 빈 본문도 마찬가지입니다. | `TestReplayAfterCommit`, `TestEmptyBodyReplays` |
| 2 | 사용자가 버튼을 연타하거나, 재시도 루프가 여러 개를 한꺼번에 보냄 | 작업은 한 번만 실행되고, 모든 요청이 그 응답을 받습니다. | `TestConcurrentStormRunsOnce` |
| 3 | 첫 요청이 느린 동안 재시도가 도착함 | 재시도는 기다렸다가 재생합니다. `LockTimeout`을 두면 기다리지 않고 `ErrInProgress`로 바로 끝나고, 호출자의 트랜잭션과 `lock_timeout`은 그대로 남습니다. | `TestLockTimeoutReturnsInProgress`, `TestInProgressLeavesTransactionUsable`, `TestLockTimeoutIsRestored` |
| 4 | 로드밸런서나 게이트웨이가 재시도를 다른 서버로 보냄 | 2, 3과 같습니다. 보장은 프로세스가 아니라 데이터베이스에서 나옵니다. 테스트는 서로 다른 커넥션을 쓰는데, 데이터베이스 입장에서는 다른 서버와 같습니다. | `TestConcurrentStormRunsOnce` |
| 5 | 커밋 전에 서버가 죽거나 연결이 끊김 | PostgreSQL이 트랜잭션을 롤백하면서 키도 함께 사라집니다. 기다리던 재시도가 작업을 실행합니다. | `TestConcurrentDuplicateRunsAfterRollback` (장애 대신 롤백으로 재현) |
| 6 | 작업이 실패하거나 패닉을 냈는데 호출자가 실수로 커밋함 | 키도 작업의 일부 쓰기도 남지 않습니다. 작업이 트랜잭션을 중단시킨 경우도 같습니다. 패닉은 호출자에게 그대로 전달됩니다. 재시도는 처음부터 다시 실행합니다. | `TestCommitAfterFailureStoresNothing`, `TestCommitAfterPanicStoresNothing`, `TestDoFailureUndoesClaim`, `TestDoPanicUndoesClaim` (*단위*) |
| 7 | REPEATABLE READ나 SERIALIZABLE 트랜잭션에서 중복 요청이 옴 | 기다리던 중복 요청은 두 번 실행되지 않고 `ErrRetry`를 받습니다. 새 트랜잭션으로 재시도하면 재생합니다. | `TestRepeatableReadReturnsErrRetry`, `TestRepeatableReadDuplicateFailsSafely` |
| 8 | 요청이 읽기 복제본으로 가거나 READ ONLY 트랜잭션에서 실행됨 | 두 어댑터 모두 `Do`가 `ErrNotPrimary`를 돌려줍니다. standby는 `Check`가 시작할 때 알려 줍니다. | `TestReadOnlyReturnsErrNotPrimary`, `TestCheck` |
| 9 | 배치 요청을 다시 보내거나, 이전 배치와 일부만 겹치거나, 같은 키를 다른 순서로 담은 배치가 동시에 옴 | 배치는 한 번만 실행되고, 호출자가 준 순서대로 재생됩니다. 일부만 완료된 묶음은 `ErrConflict`입니다. 겹치는 배치끼리 교착이 생기지 않고, 너무 큰 배치는 거부합니다. | `TestDoManyRunsOnceAndReplays`, `TestDoManyRejectsBadGroups`, `TestDoManyOppositeOrderNoDeadlock`, `TestDoManyShuffledStorm`, `TestDoManyMaxKeys` (*단위*) |
| 10 | 지문 Secret을 교체하는 롤링 배포 중에 재시도가 옴 | `Config.AcceptedSecrets`의 3단계 절차를 따르면 재시도가 계속 재생됩니다. 단계를 건너뛰면 `ErrConflict`로 드러납니다. | `TestSecretRotation` (*단위*) |
| 11 | 같은 키의 요청 두 개가 동시에 도착함 | 두 번째 요청은 첫 요청을 기다린 뒤 그 응답을 재생합니다. | `TestConcurrentDuplicateWaitsAndReplays` |
| 11 + 14 | 11과 같지만 첫 요청이 실패함 | 두 번째 요청이 작업을 실행합니다. | `TestConcurrentDuplicateRunsAfterRollback` |
| 12 | 같은 키를 다른 요청 본문이나 다른 작업(scope)에 재사용함 | `ErrConflict`. 아무것도 실행되지 않습니다. | `TestConflict`, `TestDoConflict` (*단위*) |
| 13 | 두 사용자가 우연히 같은 키 값을 보냄 | 키는 주체별로 따로이므로, 서로의 응답을 보지 않습니다. | `TestSubjectsAreIsolated` |
| 14 | 요청이 실패해 트랜잭션이 롤백됨 | 아무것도 남지 않고, 재시도하면 다시 실행됩니다. | `TestFailureIsNotRecorded` |
| 15 | TTL이 지난 키를 다시 씀 | 요청이 달라도 새 키로 취급합니다. `Cleanup`은 만료된 키를 나눠서 지우고, 새 요청이 막 넘겨받은 키는 지우지 않습니다. | `TestExpiryAndCleanup`, `TestCitusCleanup` |
| 16 | 연타나 자동 재전송이 새 키(또는 키 없이)로 같은 내용을 보냄 | `Key.Dedup`을 두면 `Window` 안의 반복은 첫 응답을 재생합니다(`Duplicate` 표시). 반복 요청의 키에도 그 응답을 저장하므로, 그 키로 재시도해도 같은 응답을 받습니다. | `TestDedupNewKeyReplays`, `TestDedupWithoutKey` (*단위*) |
| 17 | 그런 반복이 첫 요청이 아직 실행 중일 때 도착함 | 11처럼 기다렸다가 재생합니다. `LockTimeout`을 두면 `ErrInProgress`입니다. | `TestDedupConcurrentRepeatsWait` |
| 18 | `Window`가 지난 뒤 같은 내용을 다시 보냄 | 새 요청으로 실행합니다. 첫 요청의 키로 재시도하면 키로 재생합니다. | `TestDedupWindowExpires` |
| 19 | 반복이 기다리는 동안 첫 요청이 실패함 | 키도 내용도 남지 않고, 반복 요청이 실행됩니다. | `TestDedupRunsAfterRollback`, `TestDedupFailureUndoesBoth` (*단위*) |
| 20 | 다른 주체나 다른 scope의 같은 내용, 또는 다른 내용 | 반복이 아닙니다. 다른 내용에 같은 키를 쓰면 여전히 `ErrConflict`입니다. | `TestDedupDistinguishes`, `TestDedupKeyFirst` (*단위*) |
| 21 | 첫 요청이 느렸거나 잠금을 기다렸고, 끝난 직후 반복이 도착함 | `Window`는 응답을 저장한 시각부터 세므로 반복을 잡습니다. | `TestDedupWindowFromSave` |

## 테스트하지 않는 것

- **멀티 마스터 복제**: 지원하지 않습니다([설계](design.ko.md#지원하지-않는-구성) 참고).
- **데이터베이스 밖의 부수 효과**(작업 안에서 외부 API 호출 등): 롤백되어도 pgidem이 되돌릴 수 없습니다.
