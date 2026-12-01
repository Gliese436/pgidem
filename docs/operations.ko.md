# 운영 가이드 (고부하 환경)

[English](operations.md)

## 1. Cleanup 튜닝 (`batchSize` & `interval`)

`pgidem`은 장기 락과 WAL 스파이크를 피하기 위해 만료 키를 배치 단위로 삭제합니다.

- **권장 시작 값**:
  - `batchSize`: `500` – `2,000`
  - `interval`: `1m` – `5m`
- **다중 인스턴스 환경**: 모든 인스턴스가 동시에 `Cleanup`을 실행하지 않도록 `Store.RunCleanupWithJitter`를 사용하거나 실행 주기를 분산하세요.

## 2. Autovacuum 및 Bloat 관리

멱등성 요청은 `INSERT` → `UPDATE`(응답 저장) → `DELETE`(만료 정리)가 반복되므로 dead tuple이 빠르게 누적됩니다.

트래픽이 높은 환경에서는 테이블 단위로 `autovacuum`이 더 자주 돌도록 설정하는 것을 권장합니다:

```sql
ALTER TABLE pgidem_keys SET (
  autovacuum_vacuum_scale_factor = 0.02,
  autovacuum_analyze_scale_factor = 0.02,
  autovacuum_vacuum_cost_limit = 1000
);
```

## 3. 파티셔닝 도입 기준

대부분의 워크로드에서는 단일 테이블 + `expires_at` 인덱스로 충분합니다. 다음 경우에만 `created_at` 기준 일별/주별 `RANGE` 파티셔닝 도입을 권장합니다:

- 일일 적재량이 **수백만 건 이상**인 경우
- `DELETE` 기반 정리가 유입 속도를 따라가지 못해 `autovacuum`이 지연되는 경우

시간 기반 파티셔닝을 사용하면 `DELETE` 대신 오래된 파티션을 `DROP TABLE`하여 만료 데이터를 즉시 회수할 수 있습니다.
