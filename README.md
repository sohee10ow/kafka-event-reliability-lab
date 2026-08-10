# Kafka Event Reliability Lab

Spring Boot와 Kafka 소비 흐름에 **멱등 처리, 제한된 재시도, DLT 격리, transactional outbox, 관측 가능성**을 함께 적용하고 로컬에서 검증한 프로젝트입니다. TVING Service Platform Backend Engineer 지원에 필요한 비동기 이벤트 신뢰성과 장애 대응 역량을 보완하는 것이 목표입니다.

## 한눈에 보기

```mermaid
flowchart LR
    P["Kafka inbound topic"] --> C["Spring Kafka consumer"]
    C --> D{"event ID 중복?"}
    D -->|"예"| DUP["성공 처리 후 offset 진행"]
    D -->|"아니오"| API["외부 API + Idempotency-Key"]
    API -->|"성공"| TX["processed_event + outbox 동일 트랜잭션"]
    API -->|"5xx/429/연결 실패"| R["최대 2회 bounded retry"]
    API -->|"4xx/검증/매핑 오류"| DLT["원본 topic.DLT"]
    R -->|"소진"| DLT
    TX --> CDC["Debezium CDC"]
    CDC --> O["outbox topic"]
```

## 원본과 본인 변경의 경계

원본은 Lydtech Consulting의 [Kafka Idempotent Consumer](https://github.com/lydtechconsulting/kafka-idempotent-consumer)이며 Apache-2.0 라이선스를 유지했습니다.

- 원본 기준 커밋: `1d9dbd6f46a2400cb282099a6cd1b4a6a3f41490`
- 원본 기능: `processed_event` PK 기반 중복 차단, transactional outbox, Debezium CDC, 2인스턴스 component test
- 본인 변경: 예외 분류, bounded retry, DLT, 외부 API `Idempotency-Key`, Micrometer 메트릭, 장애·재처리 테스트와 운영 문서
- 수정하지 않은 영역: DB 스키마, Debezium connector/SMT, component-test-framework, 원본 Docker Compose 토폴로지
- 전체 변경 확인: `git diff 1d9dbd6f46a2400cb282099a6cd1b4a6a3f41490...HEAD`

파일별 소유권은 [docs/OWNERSHIP.md](docs/OWNERSHIP.md)에 정리했습니다.

## 실패 처리 정책

| 실패 | 처리 | 총 시도 횟수 |
|---|---|---:|
| HTTP 5xx, 429, 연결 실패 | 200ms 고정 backoff 후 재시도, 소진 시 DLT | 3 |
| HTTP 4xx(429 제외) | 즉시 DLT | 1 |
| JSON 매핑·event ID 검증 오류 | 즉시 DLT | 1 |
| 동일 event ID | 중복으로 기록하고 정상 종료 | 1 |

DLT 이름은 `<원본-topic>.DLT`이며 원본 topic, partition, offset, event ID, 예외 유형 헤더를 보존합니다. DLT topic은 원본 topic 이상의 partition 수를 가져야 합니다. 멱등 consumer는 event ID를, 원본의 non-idempotent consumer는 Kafka `topic:partition:offset` 레코드 좌표를 외부 호출의 안정적인 `Idempotency-Key`로 사용합니다.

## 관측 가능성

Prometheus 포맷은 `GET /actuator/prometheus`에서 확인합니다.

| 메트릭 | 태그 |
|---|---|
| `kafka_consumer_processing_total` | `topic`, `result=success|duplicate` |
| `kafka_consumer_processing_duration_seconds` | `topic`, `result` |
| `kafka_consumer_retry_total` | `topic` |
| `kafka_consumer_dlt_total` | `topic` |

event ID와 사용자 키는 고카디널리티를 피하기 위해 태그에 넣지 않습니다.

## 실행과 검증

요구 사항은 JDK 17과 Docker Desktop입니다. Maven 설치 없이 Wrapper를 사용합니다.

```bash
./mvnw clean test
./mvnw -DskipTests package
docker build -t ct/kafka-idempotent-consumer:latest .
./mvnw test -Pcomponent
```

Apple Silicon에서 원본 Debezium 2.2 이미지가 ARM manifest를 제공하지 않으므로 component test 전 한 번 실행합니다.

```bash
docker pull --platform linux/amd64 debezium/connect:2.2
```

로컬 데모는 원본과 동일하게 실행할 수 있습니다.

```bash
docker compose up -d
./mvnw -DskipTests package
java -jar target/kafka-idempotent-consumer-2.0.0.jar
curl http://localhost:9001/actuator/prometheus
```

Debezium connector 등록 파일은 `connector/kafka-idempotent-consumer-demo-connector.json`입니다. DLT 조사와 재투입 절차는 [docs/RUNBOOK.md](docs/RUNBOOK.md)를 따릅니다.

## 검증된 시나리오

- 동일 event ID 3회 전달 시 외부 호출·outbox 각각 1회
- 5xx 2회 후 성공 시 동일 `Idempotency-Key`로 총 3회 호출, DLT 0건
- 영구 5xx는 총 3회 시도 후 DLT 1건, DB 트랜잭션 rollback
- 429 후 성공은 재시도, 400·malformed payload·invalid event ID는 무재시도 DLT
- 장애 해제 후 같은 event ID로 DLT payload 재투입 시 outbox 1건
- 2개 consumer 인스턴스와 poll timeout을 넘는 지연 component 시나리오에서 outbox 1건
- 메트릭 태그가 `topic`, `result`로 제한됨

실행 환경과 실제 결과는 [reports/verification.md](reports/verification.md)에 기록했습니다.

## 알려진 한계와 트레이드오프

- blocking retry 동안 해당 consumer thread와 partition 진행이 지연됩니다. 재시도가 길거나 빈번한 환경에서는 retry topic/non-blocking retry가 후속 대안입니다.
- 외부 시스템이 `Idempotency-Key` 계약을 실제로 구현해야, 응답 유실 후 재호출에서도 외부 side effect 중복을 막을 수 있습니다.
- DLT 자동 재처리 API는 구현하지 않았습니다. 원인을 제거하고 운영자가 검증한 뒤 명시적으로 재투입합니다.
- 로컬 실험은 대규모 트래픽, Kubernetes 또는 상용 운영 경험을 의미하지 않습니다.
- 성능 수치는 별도 부하 실험을 수행하지 않아 기재하지 않았습니다.

## 추가 문서

- [설계 결정](docs/ADR-001-bounded-retry-and-dlt.md)
- [원본 대비 소유권](docs/OWNERSHIP.md)
- [장애 대응 Runbook](docs/RUNBOOK.md)
- [면접 설명 자료](docs/INTERVIEW_PACK.md)
- [검증 후 이력서 문장](docs/RESUME_BULLETS.md)

## License

원본과 변경 코드는 저장소의 [LICENSE](LICENSE)에 따라 Apache License 2.0을 적용합니다.
