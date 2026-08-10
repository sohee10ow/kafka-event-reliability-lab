# 이력서 문장

아래 문장은 2026-08-10 전체 integration test와 Docker 2인스턴스 component test 통과 후 작성했습니다.

- Apache-2.0 Kafka/Spring 예제를 확장해 HTTP 5xx·429·연결 실패의 최대 2회 재시도와 4xx·매핑·검증 오류의 DLT 즉시 격리 정책을 구현
- 외부 API 재시도에 event ID 기반 `Idempotency-Key`를 전달하고, 동일 event ID 3회 전달 시 외부 호출과 transactional outbox 결과가 각각 1건으로 수렴함을 테스트로 검증
- 영구 5xx에서 총 3회 시도 후 DLT 1건 생성, 원본 topic/partition/offset/event ID/예외 헤더 보존과 `processed_event`·outbox rollback을 Embedded Kafka/WireMock으로 검증
- 성공·중복·재시도·DLT·처리 시간 Micrometer 메트릭을 추가하고 tag를 topic/result로 제한해 고카디널리티 방지 계약을 단위 테스트로 검증
- Kafka·PostgreSQL·Debezium·WireMock과 애플리케이션 2개 인스턴스를 구성하고, poll timeout을 넘는 외부 응답 지연 component 시나리오에서 outbox 이벤트 1건을 확인

## 사용 시 주의

- “대규모 트래픽 운영”, “Exactly-once 보장”, “Kubernetes 운영”으로 바꾸지 않는다.
- 숫자는 위 테스트 조건과 로컬 환경을 함께 설명할 수 있을 때만 사용한다.
- 원본의 멱등 소비/outbox 구현과 본인이 추가한 retry/DLT/metrics를 구분해 말한다.
