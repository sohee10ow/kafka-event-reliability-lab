# 면접팩

## 1분 설명

“기존 Java/Spring 경험에서 부족했던 Kafka 장애 대응과 테스트 근거를 보완하기 위해 Apache-2.0 예제를 확장했습니다. 원본이 제공한 DB PK 기반 멱등 소비와 transactional outbox는 그대로 두고, 제가 listener의 예외를 삼키던 경로를 Spring Kafka error handler로 바꿨습니다. 5xx·429·연결 오류는 최대 두 번 재시도하고, 4xx·매핑·검증 오류나 재시도 소진은 DLT로 격리했습니다. 외부 호출에는 같은 event ID를 Idempotency-Key로 전달했습니다. Embedded Kafka/WireMock 테스트에서 중복 3회가 결과 1건, 5xx 2회 후 성공, 영구 실패 rollback과 DLT header, 장애 해제 후 replay를 검증했고, Docker의 두 consumer 인스턴스와 Debezium component test도 통과시켰습니다. 로컬 검증이므로 대규모 운영 경험으로 표현하지는 않습니다.”

## 핵심 코드 흐름

1. listener가 event ID header와 payload를 읽는다.
2. `processed_event` insert로 중복을 먼저 차단한다.
3. 외부 API에 event ID 기반 `Idempotency-Key`를 전달한다.
4. 성공하면 같은 DB 트랜잭션에 outbox를 기록한다.
5. retryable 예외는 error handler가 2회 재호출한다.
6. non-retryable 또는 소진 예외는 원본 메타데이터와 함께 DLT로 발행한다.
7. 성공·중복·재시도·DLT·처리 시간을 low-cardinality metric으로 남긴다.

## 압박 질문

### DB insert 후 외부 API가 성공했는데 응답만 유실되면요?

트랜잭션은 rollback되어 Kafka가 재시도하지만 외부 side effect는 이미 발생할 수 있습니다. 그래서 같은 `Idempotency-Key`를 전달했습니다. 실제 보장은 외부 시스템이 키와 응답을 저장하는 계약까지 구현해야 완성됩니다.

### 왜 blocking retry인가요?

7~10일 프로젝트에서 실패 분류와 복구 가능성을 명확히 검증하기 위한 작은 상한의 선택입니다. retry가 길거나 빈번하면 partition 처리량이 떨어지므로 retry topic/non-blocking retry로 전환해야 합니다.

### DLT 발행도 실패하면요?

현재 로컬 범위에서는 broker 가용성을 전제로 했습니다. 운영에서는 producer delivery 설정, DLT 발행 실패 경보, offset commit 정책과 복구 절차를 추가 검증해야 합니다.

### 중복을 성공으로 보는 이유는요?

동일 event ID의 비즈니스 결과가 이미 커밋됐다는 의미이므로 다시 side effect를 만들 필요가 없습니다. 정상 완료해야 offset이 진행되고 중복 루프를 피할 수 있습니다.

### event ID를 metric tag로 넣지 않은 이유는요?

event ID는 값의 수가 계속 증가해 시계열 비용과 조회 성능을 악화시킵니다. metric에는 topic과 bounded result만 두고 개별 추적은 구조화 로그/trace의 대상입니다.

### 정확히 한 번 처리인가요?

아닙니다. Kafka 전달은 재발생할 수 있고, DB PK와 outbox로 최종 비즈니스 결과를 한 번으로 수렴시키는 effectively-once 패턴입니다. 외부 API까지 포함하면 idempotency 계약이 필요합니다.

### 대규모 트래픽에서 검증했나요?

아닙니다. Embedded Kafka로 실패 분류를 검증하고 Docker 2인스턴스에서 poll timeout 초과 지연과 CDC 시나리오를 실행했습니다. 대규모 성능이나 Kubernetes 운영 경험으로 주장하지 않습니다.
