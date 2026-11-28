# challenge-service

Phase 08의 챌린지 정의, 참여, 진행, 완료를 담당합니다. Kotlin, Java 25, Spring Boot 4, PostgreSQL/Flyway, Kafka를 사용합니다. 서비스별 DB와 계약을 소유하며 platform-common 패키지 의존성은 없습니다.

## 실행과 검증

Java 25 및 Docker가 있는 환경에서 `./gradlew build koverVerify`를 실행합니다. 통합 테스트는 Testcontainers PostgreSQL과 Kafka, 로컬 HTTP JWKS를 사용합니다. API 및 완료 이벤트 계약 초안은 `contracts/`에 있습니다.

설정 환경 변수는 `CHALLENGE_DB_URL`, `CHALLENGE_DB_USER`, `CHALLENGE_DB_PASSWORD`, `CHALLENGE_KAFKA_BOOTSTRAP_SERVERS`, `CHALLENGE_JWT_ISSUER`, `CHALLENGE_JWT_JWKS_URI`입니다. Kafka 완료 Topic은 `challenge.participation.events`이며 참여 ID가 키입니다. 운영 브로커에서 Topic과 ACL을 구성합니다. Outbox는 브로커 ACK 뒤에 발행 상태를 저장하므로 재전송 시 같은 CloudEvent ID가 유지됩니다.

## 범위

- HTTP는 공개 목록·상세, 관리자 초안 생성, 본인 참여·완료·이력 조회를 제공합니다. 초안 생성에는 계약 초안의 관리 scope와 MFA를 요구합니다.
- 게시와 자동 참여는 신뢰된 애플리케이션 포트로 구현했습니다. 초안에 게시 HTTP 경로와 시스템 이벤트의 입력 타입·Topic이 없으므로 관련 인바운드 어댑터는 계약 확정 후 연결합니다.
- 반복형 정의는 초기화 정책(D-B09)이 확정될 때까지 HTTP 400으로 거부합니다. 응답의 `recurrence`는 null이며 계약에서 예약합니다.
- 누적형은 시스템 이벤트 진행을 요구합니다. 직접 진행 방식은 정책 확정 전까지 정의 단계에서 거부합니다. 보상은 챌린지별 설정을 완료 이벤트에 스냅샷으로 전달합니다.
- 멱등 응답은 보존 정책 확정 전 DB에 유지합니다. JWT의 계정 상태는 토큰 만료까지 발급 시점의 상태에 의존합니다.
