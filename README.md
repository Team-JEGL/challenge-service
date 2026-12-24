# challenge-service

Phase 08의 챌린지 정의, 참여, 진행, 완료를 담당합니다. Kotlin, Java 25, Spring Boot 4, PostgreSQL/Flyway, Kafka를 사용합니다. 서비스별 DB와 계약을 소유하며 platform-common 패키지 의존성은 없습니다.

## 실행과 검증

Java 25 및 Docker가 있는 환경에서 `./gradlew build koverVerify`를 실행합니다. 통합 테스트는 Testcontainers PostgreSQL과 Kafka, 로컬 HTTP JWKS를 사용합니다. API 및 완료 이벤트 계약 초안은 `contracts/`에 있습니다.

설정 환경 변수는 `CHALLENGE_DB_URL`, `CHALLENGE_DB_USER`, `CHALLENGE_DB_PASSWORD`, `CHALLENGE_KAFKA_BOOTSTRAP_SERVERS`, `CHALLENGE_JWT_ISSUER`, `CHALLENGE_JWT_JWKS_URI`, 선택 값 `CHALLENGE_HIDDEN_REWARDS_ENABLED`(기본 `false`)입니다. 공개 챌린지 보상 배지 검증 설정은 아래 표를 참고합니다. Kafka 완료 Topic은 `challenge.participation.events`이며 참여 ID가 키입니다. 운영 브로커에서 Topic과 ACL을 구성합니다. Outbox는 브로커 ACK 뒤에 발행 상태를 저장하므로 재전송 시 같은 CloudEvent ID가 유지됩니다.

## 범위

- HTTP는 공개 목록·상세, 관리자 초안 생성·게시·진행 갱신, 본인 참여·완료·이력 조회를 제공합니다. 관리자 요청에는 `challenge:manage`와 MFA가 필요합니다.
- `POST /api/v1/challenges/{challengeId}/publish`는 초안을 게시하고, 재호출 시 같은 게시 정보를 HTTP 200으로 반환합니다. 종료 시각(`endsAt`)에 도달했거나 지난 초안은 HTTP 409 `CHALLENGE_DRAFT_EXPIRED`를, `CLOSED` 정의는 HTTP 409 `CHALLENGE_NOT_OPEN`을 반환합니다. 정의 게시에 해당하는 Kafka 이벤트 계약은 없습니다.
- `POST /api/v1/challenges/{challengeId}/progress`는 `SYSTEM_EVENT` 챌린지에 대해 대상 `userId`와 양의 정수 `increment`를 받아 HTTP 204를 반환합니다. 이 API는 Activity 입력 경로가 아니며 관리자 보정·E2E 용도입니다. 실제 진행 입력은 E3-02에서 Kafka로 수신하여 `progress(SystemProgress)` 포트에 연결합니다. 수동 참여 모드에서는 대상 사용자가 먼저 참여해야 하며, 자동 참여 모드에서는 진행 요청이 참여를 생성할 수 있습니다. 같은 관리자가 동일한 UUIDv7 `Idempotency-Key`로 동일 요청을 재시도하면 진행도와 보상은 한 번만 반영됩니다.
- 반복형 정의는 초기화 정책(D-B09)이 확정될 때까지 HTTP 400으로 거부합니다. 응답의 `recurrence`는 null이며 계약에서 예약합니다.
- 누적형은 시스템 이벤트 진행을 요구합니다. 직접 진행 방식은 정책 확정 전까지 정의 단계에서 거부합니다. 보상은 챌린지별 설정을 완료 이벤트에 스냅샷으로 전달합니다.
- 멱등 응답은 보존 정책 확정 전 DB에 유지합니다. JWT의 계정 상태는 토큰 만료까지 발급 시점의 상태에 의존합니다.

## 공개 챌린지 보상 배지 검증 (D-V41-107)

공개 챌린지 생성(`POST /api/v1/challenges`)과 초안 게시(`POST /api/v1/challenges/{challengeId}/publish`) 시, 보상 목록의 모든 `kind=BADGE` 항목(`hidden: true` 보상 포함)에 대해 reward-service의 `GET /api/v1/internal/badge-reward-eligibility/{badgeId}`를 호출합니다. 이미 `PUBLISHED`인 챌린지의 게시 재호출과 기존 성공 요청의 멱등 재현은 재검증하지 않습니다.

- **단일 거부 응답:** 하나라도 `eligible=false`이면 어떤 배지가 어떤 사유(숨김·비활성·미출시·없는 ID)로 거부됐는지 구별하지 않는 단일 오류 `409 CHALLENGE_BADGE_REWARD_NOT_ELIGIBLE`(`errors`·`detail`·배지 ID 없음)를 반환합니다.
- **fail-closed:** reward-service 장애(5xx), 시간 초과, 401/403, 비정상 응답, 토큰 발급 실패, 클라이언트 미설정 시 `503 DEPENDENCY_UNAVAILABLE`로 생성·게시를 거부합니다.
- **서비스 토큰:** `svc-challenge` 클라이언트가 `client_credentials` + `private_key_jwt`(RS256)로 `scope=reward.badge:verify`(발급 토큰 `aud: reward-service`) 토큰을 발급받아 캐시(만료 60초 전 갱신)합니다. 캐시된 토큰으로 `401`을 받으면 캐시를 비우고 남은 시간 예산 안에서 1회 재발급 후 재시도하며, 5xx·시간 초과는 임의 재시도하지 않습니다. 리다이렉트는 따라가지 않습니다.
- **기존 `hidden` 보상과의 관계:** 보상 항목별 `hidden` 장치는 공개 챌린지 응답에서 보상을 가리는 표시용 장치(`CHALLENGE_HIDDEN_REWARDS_ENABLED`)로 그대로 유지됩니다. 공개 보상 배지 검증은 이와 별개로 `hidden: true`인 배지 보상에도 동일하게 적용됩니다.

### 배지 검증 환경 변수

실제 키 값이나 비밀은 저장소에 두지 않고 환경 변수·비밀 마운트로 주입합니다.

| 환경 변수 | 기본값 | 설명 |
| --- | --- | --- |
| `CHALLENGE_REWARD_BADGE_ELIGIBILITY_ENABLED` | `true` | 배지 공개 보상 검증 활성화 플래그 |
| `CHALLENGE_REWARD_BASE_URL` | (비어 있음) | reward-service 내부 기준 URL (예: `http://reward-service:8080`) |
| `CHALLENGE_REWARD_TOKEN_URL` | (비어 있음) | auth-service OAuth2 토큰 엔드포인트 URL (`.../oauth2/token`) |
| `CHALLENGE_REWARD_ASSERTION_AUDIENCE` | `CHALLENGE_REWARD_TOKEN_URL` | `private_key_jwt`의 `aud` 클레임 값(내부 URL과 발급자 토큰 URL이 다를 때 지정) |
| `CHALLENGE_REWARD_CLIENT_ID` | `svc-challenge` | 서비스 OAuth 클라이언트 ID |
| `CHALLENGE_REWARD_CLIENT_KEY_PATH` | (비어 있음) | 마운트된 `svc-challenge` 개인 RSA JWK(2048비트 이상, `kid`·`alg=RS256`·`use=sig`) 파일 경로 |
| `CHALLENGE_REWARD_CLIENT_KEY` | (비어 있음) | 인라인 개인 RSA JWK JSON (`CLIENT_KEY_PATH`와 둘 중 하나만 지정) |
| `CHALLENGE_REWARD_TIMEOUT` | `PT3S` | 요청당 검증 전체 시간 상한(허가 대기·토큰 발급·모든 배지 조회 포함) |
| `CHALLENGE_REWARD_MAX_CONCURRENT` | `16` | 동시 검증 상한 |

### 기능 플래그가 꺼져 있을 때의 동작 (`CHALLENGE_REWARD_BADGE_ELIGIBILITY_ENABLED=false`)

- auth-service 토큰 엔드포인트와 reward-service를 호출하지 않습니다.
- `BADGE` 보상이 없는 챌린지(`EXPERIENCE`, `POINT`, 보상 없음)의 생성·게시, 이미 저장된 생성 요청의 멱등 재현, 이미 게시된 챌린지의 게시 재호출은 정상 처리합니다.
- **`BADGE` 보상이 포함된 신규 생성·초안 게시는 `hidden` 여부와 무관하게 `503 DEPENDENCY_UNAVAILABLE`로 보수적으로 거부합니다.**
- **이유:** 검증이 꺼진 상태에서 공개 보상 배지를 허용하면, 운영 활성화 전 구간이나 설정 실수로 플래그가 꺼졌을 때 숨김(`HIDDEN`)·비활성(`INACTIVE`)·미출시(`launch_flag=false`) 배지가 검증 없이 공개 챌린지에 등록·게시되어 공개 조회로 노출될 수 있습니다(D-V41-107·109 위반). 배지 검증 준비가 끝난 뒤 플래그를 켜서(`true`) 검증을 통과한 배지만 허용합니다.

### 비공개 빌드·배포 검사 연동 지점 (D-V41-108)

공개 보상 목록에 `HIDDEN` 배지가 포함되면 실패하는 검사는 실제 카탈로그 코드 목록을 쓰므로 이 공개 저장소에 두지 않고 비공개 저장소에서 따로 실행합니다. 비공개 검사는 아래 두 입력 지점 중 하나에서 공개 챌린지의 `BADGE` 보상 목록을 읽어 비공개 배지 카탈로그(`badgeId` ↔ `code`(예: 자리표시자 `BXX`) ↔ `condition_visibility`)와 대조합니다.

1. 배포·시드용 `ChallengeDraft` / `AdminChallenge` JSON 배열의 `rewards[]` 중 `kind == "BADGE"` 항목(`badgeId`, `hidden`)
2. 아래 읽기 전용 SQL 점검 쿼리 출력(행 단위 JSON 또는 CSV: `challenge_id`, `status`, `reward_index`, `badge_id`, `hidden`)

입력 JSON 예시(자리표시자 UUID·코드 사용):

```json
[
  {
    "challengeId": "01940000-0000-7000-8000-000000000001",
    "status": "PUBLISHED",
    "rewards": [
      { "kind": "BADGE", "badgeId": "01940000-0000-7000-8000-000000000002", "hidden": false }
    ]
  }
]
```

### 운영 활성화 순서

1. 비밀 저장소에 `svc-challenge` 전용 RS256 개인 RSA JWK(2048비트 이상, `kid`·`alg=RS256`·`use=sig`)를 등록하고 공개키만 HTTPS JWKS URI에 게시합니다.
2. `auth-service`(PR #32)를 배포하고 `auth.oauth.clients[]`에 `svc-challenge`(공개 JWKS URI, `service-scopes=reward.badge:verify`)를 등록합니다.
3. `reward-service`(PR #16)를 배포하고 `REWARD_BADGE_VERIFY_CLIENTS=svc-challenge`를 설정해 `GET /api/v1/internal/badge-reward-eligibility/{badgeId}`를 활성화합니다.
4. `challenge-service`에 위 `CHALLENGE_REWARD_*` 환경 변수와 키 경로를 주입하고 `CHALLENGE_REWARD_BADGE_ELIGIBILITY_ENABLED=true`로 기동합니다(auth·reward보다 먼저 배포해야 한다면 임시로 `false`로 배포한 뒤 2~3단계 완료 후 `true`로 전환합니다).

## 숨은 보상

- 관리자는 생성 요청의 보상 항목에 `hidden: true`를 지정할 수 있습니다. 경험치, 포인트, 배지 모두 숨길 수 있으며 값은 `definition.rewards[].hidden`에 저장합니다. 이 값이 없는 기존 정의는 공개 보상으로 읽습니다.
- 공개 목록·상세(`GET /api/v1/challenges`, `GET /api/v1/challenges/{challengeId}`)는 토큰 종류와 상관없이 숨은 보상을 빼고 나머지 순서를 유지합니다. 숨김 표시, 숨은 개수, 자리표시 항목은 없으므로 숨은 보상만 있는 챌린지는 보상 없는 챌린지와 구별되지 않습니다. 획득한 배지는 reward-service의 `/badges/me`에서 확인합니다.
- 관리자 생성·게시 응답은 모든 보상과 각 항목의 `hidden`을 반환합니다. 보상 20개 제한은 숨은 보상을 포함해 셉니다.
- 완료 이벤트 `challenge.participation.completed.v1`은 바뀌지 않습니다. 숨은 보상도 `rewards`에 들어가며 `hidden` 키는 없습니다.
- `CHALLENGE_HIDDEN_REWARDS_ENABLED`가 `false`이면 `hidden: true`가 있는 생성 요청을 HTTP 400 `VALIDATION_FAILED`로 거부합니다. 이미 저장된 숨은 보상은 계속 가립니다. 숨은 보상이 저장된 뒤에는 이 필드를 모르는 이전 버전이 숨은 보상을 공개하므로, 이전 버전으로 롤백하지 않고 수정 버전을 배포합니다.
- 기존 보상은 자동으로 숨기지 않습니다. 관리자는 아래 읽기 전용 쿼리로 배지 보상과 숨김 여부를 점검합니다.

```sql
-- 읽기 전용 점검: 배지 보상이 있는 챌린지와 각 보상의 숨김 여부
select c.id as challenge_id,
       c.status,
       r.ordinality - 1 as reward_index,
       r.reward ->> 'badgeId' as badge_id,
       coalesce((r.reward ->> 'hidden')::boolean, false) as hidden
from challenge c
cross join lateral jsonb_array_elements(c.definition -> 'rewards') with ordinality as r(reward, ordinality)
where r.reward ->> 'kind' = 'BADGE'
order by c.created_at, c.id, reward_index;
```

## MN56 챌린지 라이프사이클 재검증

MN56의 challenge-service 이미지를 새 리비전으로 교체합니다. 현재 Auth는 `challenge:manage`를 발급하지 않으므로, 격리 스택에서는 기존 E2E 초안 생성에 사용한 테스트 서명 방식으로 관리 scope와 MFA가 있는 토큰을 준비합니다. 관리 토큰으로 누적형(`CUMULATIVE`, `SYSTEM_EVENT`, 수동 참여) 초안을 생성하고 게시한 뒤, 실제 사용자 토큰으로 참여합니다. 관리 토큰으로 같은 사용자의 진행도를 목표까지 올리고 동일 키를 재전송합니다. 사용자 이력의 완료 상태, Kafka 완료 이벤트, Reward 원장 지급 내역에서 완료 및 지급이 한 번인지 확인합니다.
