# Kafka 소비 장애 대응 Runbook

## 1. 먼저 확인할 것

1. `kafka_consumer_dlt_total` 증가와 원본 topic을 확인한다.
2. `kafka_consumer_retry_total` 증가율로 일시 장애인지 poison message인지 구분한다.
3. 외부 API 상태와 429/5xx 비율을 확인한다.
4. DLT record의 원본 topic, partition, offset, event ID, 예외 유형 헤더를 보존한다.

DLT record를 로그나 티켓에 원문으로 복사하기 전 개인정보·민감정보 포함 여부를 확인한다.

## 2. 분류

| 관찰 | 의미 | 행동 |
|---|---|---|
| 5xx/429/연결 오류 후 성공 | 순간 장애 | 증가율 관찰, 추가 조치 없음 |
| 3회 실패 후 DLT | 외부 장애 지속 | 의존성 복구 확인 후 재투입 |
| 4xx | 계약/입력 오류 | producer 또는 매핑 계약 수정 후 재투입 |
| mapping/validation 오류 | poison message | payload/header 교정 후 재투입 |
| duplicate 증가 | 재전달/producer 중복 가능 | outbox 1건 확인, 원인 추적 |

## 3. 재처리 조건

- 외부 의존성이 정상이고 같은 요청의 성공 가능성을 확인한다.
- producer 계약 또는 payload 오류가 수정됐다.
- 원본 event ID를 유지한다.
- 외부 시스템이 `Idempotency-Key`를 지원하는지 확인한다.
- 재처리 전후 outbox와 외부 비즈니스 결과 건수를 기록한다.

## 4. 수동 재투입 절차

자동 replay API는 없습니다. DLT에서 추출한 원본 key/value와 event ID header를 원본 topic에 다시 발행합니다.

```text
source: <original-topic>.DLT
target: <original-topic>
key: 원본 key
value: 원본 value
header demo_eventIdHeader: 원본 event ID
```

재투입 후 다음을 확인합니다.

1. 대상 event ID가 `processed_event`에 1건 존재한다.
2. outbox 이벤트가 1건만 생성됐다.
3. 외부 API 호출이 같은 `Idempotency-Key`를 사용했다.
4. 새로운 DLT record가 생성되지 않았다.
5. 성공 메트릭이 1 증가했다.

이 절차는 `dltRecordCanBeReplayedWithTheSameEventIdAfterDependencyRecovery` 테스트로 재현됩니다.

## 5. 중단 기준

- 재투입 이벤트가 다시 DLT로 이동하면 반복 재투입하지 않는다.
- 외부 시스템이 idempotency를 보장하지 않거나 side effect 여부를 확인할 수 없으면 서비스 담당자 확인 전 중단한다.
- DLT가 급증하면 개별 replay보다 consumer 일시 정지, 원인 제거, 처리량 계획을 우선한다.
