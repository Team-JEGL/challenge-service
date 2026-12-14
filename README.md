# challenge-service

Phase 08의 챌린지 정의, 참여, 진행, 완료를 담당합니다. Kotlin, Java 25, Spring Boot 4, PostgreSQL/Flyway, Kafka를 사용합니다. 서비스별 DB와 계약을 소유하며 Ggyaal Platform(꺌, `platform-common`) 패키지 의존성은 없습니다.

## 실행과 검증

Java 25 및 Docker가 있는 환경에서 `./gradlew build koverVerify`를 실행합니다. 통합 테스트는 Testcontainers PostgreSQL과 Kafka, 로컬 HTTP JWKS를 사용합니다. API 및 완료 이벤트 계약 초안은 `contracts/`에 있습니다.

설정 환경 변수는 `CHALLENGE_DB_URL`, `CHALLENGE_DB_USER`, `CHALLENGE_DB_PASSWORD`, `CHALLENGE_KAFKA_BOOTSTRAP_SERVERS`, `CHALLENGE_JWT_ISSUER`, `CHALLENGE_JWT_JWKS_URI`입니다. Kafka 완료 Topic은 `challenge.participation.events`이며 참여 ID가 키입니다. 운영 브로커에서 Topic과 ACL을 구성합니다. Outbox는 브로커 ACK 뒤에 발행 상태를 저장하므로 재전송 시 같은 CloudEvent ID가 유지됩니다.

## 범위

- HTTP는 공개 목록·상세, 관리자 초안 생성·게시·진행 갱신, 본인 참여·완료·이력 조회를 제공합니다. 관리자 요청에는 `challenge:manage`와 MFA가 필요합니다.
- `POST /api/v1/challenges/{challengeId}/publish`는 초안을 게시하고, 재호출 시 같은 게시 정보를 HTTP 200으로 반환합니다. 종료 시각(`endsAt`)에 도달했거나 지난 초안은 HTTP 409 `CHALLENGE_DRAFT_EXPIRED`를, `CLOSED` 정의는 HTTP 409 `CHALLENGE_NOT_OPEN`을 반환합니다. 정의 게시에 해당하는 Kafka 이벤트 계약은 없습니다.
- `POST /api/v1/challenges/{challengeId}/progress`는 `SYSTEM_EVENT` 챌린지에 대해 대상 `userId`와 양의 정수 `increment`를 받아 HTTP 204를 반환합니다. 이 API는 Activity 입력 경로가 아니며 관리자 보정·E2E 용도입니다. 실제 진행 입력은 E3-02에서 Kafka로 수신하여 `progress(SystemProgress)` 포트에 연결합니다. 수동 참여 모드에서는 대상 사용자가 먼저 참여해야 하며, 자동 참여 모드에서는 진행 요청이 참여를 생성할 수 있습니다. 같은 관리자가 동일한 UUIDv7 `Idempotency-Key`로 동일 요청을 재시도하면 진행도와 보상은 한 번만 반영됩니다.
- 반복형 정의는 초기화 정책(D-B09)이 확정될 때까지 HTTP 400으로 거부합니다. 응답의 `recurrence`는 null이며 계약에서 예약합니다.
- 누적형은 시스템 이벤트 진행을 요구합니다. 직접 진행 방식은 정책 확정 전까지 정의 단계에서 거부합니다. 보상은 챌린지별 설정을 완료 이벤트에 스냅샷으로 전달합니다.
- 멱등 응답은 보존 정책 확정 전 DB에 유지합니다. JWT의 계정 상태는 토큰 만료까지 발급 시점의 상태에 의존합니다.

## MN56 챌린지 라이프사이클 재검증

MN56의 challenge-service 이미지를 새 리비전으로 교체합니다. 현재 Auth는 `challenge:manage`를 발급하지 않으므로, 격리 스택에서는 기존 E2E 초안 생성에 사용한 테스트 서명 방식으로 관리 scope와 MFA가 있는 토큰을 준비합니다. 관리 토큰으로 누적형(`CUMULATIVE`, `SYSTEM_EVENT`, 수동 참여) 초안을 생성하고 게시한 뒤, 실제 사용자 토큰으로 참여합니다. 관리 토큰으로 같은 사용자의 진행도를 목표까지 올리고 동일 키를 재전송합니다. 사용자 이력의 완료 상태, Kafka 완료 이벤트, Reward 원장 지급 내역에서 완료 및 지급이 한 번인지 확인합니다.
