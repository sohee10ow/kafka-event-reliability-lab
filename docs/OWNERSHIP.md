# 원본 대비 소유권

## 기준

- Upstream: <https://github.com/lydtechconsulting/kafka-idempotent-consumer>
- 기준 커밋: `1d9dbd6f46a2400cb282099a6cd1b4a6a3f41490`
- 라이선스: Apache-2.0, 원본 `LICENSE` 보존
- 증명 명령: `git diff --stat 1d9dbd6f46a2400cb282099a6cd1b4a6a3f41490...HEAD`

## 기능 경계

| 영역 | 원본 기능 | 본인 변경 |
|---|---|---|
| 멱등 소비 | `processed_event` PK와 `saveAndFlush`로 중복 차단 | 중복만 정상 완료하고 일반 예외는 error handler로 전달, 결과 메트릭 추가 |
| Outbox | DB 트랜잭션에 outbox 저장, Debezium CDC 발행 | 실패 시 processed/outbox 동시 rollback을 DLT 테스트로 증명 |
| 외부 연동 | WireMock HTTP 호출 | event ID 또는 Kafka 레코드 좌표 기반 `Idempotency-Key`, 5xx/429/연결 오류와 4xx 분류 |
| 장애 처리 | listener 내부 일반 예외 log-and-swallow | `DefaultErrorHandler`, 최대 2회 재시도, `<topic>.DLT` 격리 |
| 관측 | 애플리케이션 로그 | 처리/중복/재시도/DLT/처리 시간 Micrometer 메트릭 |
| 검증 | 기본 integration test, 2인스턴스 component test | 8개 reliability integration test와 3개 metric unit test |
| 실행성 | 시스템 Maven 필요 | Maven Wrapper 3.3.4 추가, JDK 17로 검증, 의존성 POM 호환성 보완 |

## 변경 파일

| 파일 | 본인 변경 이유 |
|---|---|
| `KafkaDemoConfiguration.java` | 공통 error handler, DLT recoverer, retry 정책, delivery-attempt header |
| `consumer/*` 3개 | swallow 제거, 중복/성공 메트릭, 예외 전파 |
| `DemoService.java` | 외부 호출 예외 분류, `Idempotency-Key`, event ID 검증 경계 |
| `exception/KafkaDemoValidationException.java` | 검증 실패와 개발 결함 분리 |
| `metrics/*` | bounded tag 메트릭과 retry/DLT callback |
| `application.yml`, `pom.xml` | Actuator/Prometheus 및 재현 가능한 build |
| `KafkaEventReliabilityIntegrationTest.java` | 중복, 장애, DLT header/rollback/replay 계약 검증 |
| `KafkaProcessingMetricsTest.java` | meter 값과 허용 tag key 검증 |
| `README.md`, `docs/*`, `reports/*` | 소유권·설계·운영·검증 근거 |

## 수정하지 않은 영역

- Flyway DB schema와 entity 모델
- Debezium connector JSON과 outbox SMT
- Docker Compose 서비스 구성
- 원본 component test 및 외부 component-test-framework

원본 기능을 본인의 신규 구현으로 표현하지 않습니다. 본인 기여는 위 diff와 별도 feature commit으로만 주장합니다.
