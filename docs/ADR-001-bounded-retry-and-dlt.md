# ADR-001: bounded retry와 DLT를 이용한 실패 격리

- 상태: Accepted
- 결정일: 2026-08-10

## 문제

원본 listener는 중복뿐 아니라 일반 예외도 잡아 로그만 남겼습니다. 이 경우 Kafka offset이 진행되어 실패 이벤트를 복구할 수 없고, 외부 장애와 잘못된 요청을 같은 방식으로 처리합니다.

## 결정

Spring Kafka의 `DefaultErrorHandler`와 `DeadLetterPublishingRecoverer`를 공통 listener factory에 연결합니다.

- 5xx, 429, 연결 실패: 200ms 고정 backoff, 최초 처리 이후 최대 2회 재시도
- 429 이외 4xx, JSON 매핑, event ID 검증: 재시도 없이 DLT
- 재시도 소진: 같은 partition의 `<원본-topic>.DLT`
- 중복 event ID: 이미 처리된 성공으로 간주하고 offset 진행
- 외부 호출: 멱등 경로는 event ID, non-idempotent 경로는 Kafka `topic:partition:offset`을 사용해 모든 재시도에 같은 `Idempotency-Key`를 전달

## 이유

3회라는 작은 상한은 장애를 무한정 끌지 않으면서 순간적인 외부 오류를 흡수합니다. 영구 오류와 poison message는 DLT로 격리해 정상 이벤트의 진행을 회복합니다. 동일 키 전달은 외부 side effect에 대한 멱등 계약을 명시합니다.

## 결과와 위험

- 장점: 실패 이벤트를 잃지 않고 조사·재처리할 수 있으며, 오류 유형별 호출 횟수를 테스트할 수 있습니다.
- 단점: blocking retry 중 consumer thread가 멈추므로 partition 처리량과 tail latency가 나빠질 수 있습니다.
- 운영 전제: DLT partition 수, 보존 기간, 경보, 외부 시스템의 idempotency 저장 정책이 필요합니다.
- 후속 대안: 긴 backoff나 높은 오류율에는 retry topic/non-blocking retry를 적용하고 재시도 순서 보장 요구를 별도로 결정합니다.

## 제외한 대안

- listener 내부 무한 retry: poll timeout과 리밸런싱을 악화시키고 poison message를 격리하지 못함
- 모든 오류 즉시 DLT: 순간적인 5xx/429도 운영 개입이 필요해짐
- 자동 DLT replay API: 원인 미해결 상태에서 재처리 루프를 만들 위험이 있어 현재 범위에서 제외
