# 검증 리포트

- 검증일: 2026-08-10
- OS: macOS (Apple Silicon)
- Java: Temurin/OpenJDK 17.0.10
- Maven: Wrapper 3.3.4, Maven 3.9.9
- Docker Engine: 28.5.1
- Upstream 기준: `1d9dbd6f46a2400cb282099a6cd1b4a6a3f41490`

## Baseline 복구

원본의 Spring Cloud Contract 4.0.1 parent가 더 이상 정상 Maven 응답을 제공하지 않는 Restlet repository를 참조해 transitive test support가 누락됐습니다. Spring Boot 전체 업그레이드 없이 `spring-cloud-test-support:4.0.1` test dependency를 직접 선언해 원본 integration test를 재현했습니다.

Apple Silicon에서는 `debezium/connect:2.2`에 ARM64 manifest가 없어 첫 component test가 container startup에서 실패했습니다. 원본 버전을 유지하고 다음 공식 amd64 이미지를 Docker Desktop 에뮬레이션으로 받아 재실행했습니다.

```bash
docker pull --platform linux/amd64 debezium/connect:2.2
```

## 실행 명령

```bash
JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home \
  ./mvnw clean test

JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home \
  ./mvnw -DskipTests package

docker build -t ct/kafka-idempotent-consumer:latest .

JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home \
  ./mvnw test -Pcomponent
```

## 확인된 결과

| 구분 | 테스트 | 결과 |
|---|---:|---|
| reliability integration | 8 | 통과 |
| 원본 idempotent integration | 3 | 통과 |
| 원본 outbox integration | 1 | 통과 |
| metrics unit | 3 | 통과 |
| Docker idempotent component | 2 | 통과 |
| Docker transactional outbox component | 2 | 통과 |

Docker component test는 서비스 2개 인스턴스를 기동했습니다. component-test-framework의 poll timeout 초과 지연 시나리오에서 non-idempotent 출력 2건과 idempotent 출력 1건을 확인했고, Debezium CDC outbox 테스트 두 시나리오는 각각 출력 1건을 확인했습니다. 테스트는 출력 건수를 단언하며 특정 인스턴스로의 재전달 자체를 직접 단언하지는 않습니다.

## 테스트로 증명한 계약

- 중복 3회 → 외부 호출 1회, outbox 1건, success 1/duplicate 2
- transient 5xx 2회 → 동일 idempotency key로 3번째 성공, DLT 없음
- permanent 5xx → 총 3회 호출, DLT 1건, processed/outbox 0건
- 429 → 재시도 후 성공
- 400/malformed/invalid event ID → 재시도 없이 DLT
- DLT payload → 의존성 복구 후 같은 event ID로 재투입, outbox 1건
- metric tag key → `topic`, `result` 외 값 없음

## 제한

- 로컬 단일 Mac 검증이며 부하·성능 측정을 수행하지 않았습니다.
- DLT 자동 replay와 Grafana dashboard는 범위에서 제외했습니다.
- 외부 시스템 내부의 `Idempotency-Key` 저장 동작은 WireMock header 검증까지만 수행했습니다.
- 이 결과는 대규모 트래픽이나 Kubernetes 상용 운영 경험을 대체하지 않습니다.
