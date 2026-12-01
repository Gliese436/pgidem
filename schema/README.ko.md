# 스키마 마이그레이션 및 롤백 가이드

[English](README.md)

## 파일 구성

| 파일 | 용도 |
| :--- | :--- |
| `001_init.sql` | 초기 테이블 및 만료 인덱스 생성 |
| `002_add_headers.sql` | `Response.Headers` 저장을 위한 `headers jsonb` 컬럼 추가 |
| `002_add_headers.down.sql` | `headers` 컬럼 제거 (롤백용) |

## 무중단 업그레이드 절차 (`001` → `002`)

1. **구버전 애플리케이션이 실행 중인 상태에서 `002_add_headers.sql`을 먼저 적용**합니다.
   - `ADD COLUMN IF NOT EXISTS headers jsonb` (NULL 허용, 기본값 없음)는 PostgreSQL에서 메타데이터만 변경하므로 테이블 리라이트나 장기 락이 발생하지 않습니다.
2. **`headers`를 읽고 쓰는 신버전 애플리케이션을 배포**합니다.

## 롤백 절차

1. **애플리케이션을 먼저 이전 버전으로 롤백**하여 실행 중인 인스턴스가 `headers` 컬럼을 조회하지 않도록 합니다.
2. 스키마까지 되돌려야 하는 경우에만 `002_add_headers.down.sql`을 실행합니다:
   ```sql
   ALTER TABLE pgidem_keys DROP COLUMN IF EXISTS headers;
   ```
   > 주의: `headers` 컬럼을 삭제하면 기존 키에 저장된 응답 헤더 데이터가 영구적으로 삭제됩니다.
