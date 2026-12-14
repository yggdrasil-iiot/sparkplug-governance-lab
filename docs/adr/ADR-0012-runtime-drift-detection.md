# ADR-0012 — 런타임 스키마 드리프트 감지(Detect-Only) 및 배포 사후 관측 체계

- 상태: **Accepted**
- 일자: 2026-06-11
- 관계: ADR-0007(사전 배포 게이트)의 **사후 런타임 관측 및 피드백 보완 체계**. 소스 코드: `src/.../drift/`, 모니터 데몬: `DriftMonitor`, 데모: `DriftMonitorDemo.java`.

## 1. 배경 및 맥락 (Context)
ADR-0007은 스키마 레지스트리와 CI 게이트로 배포 사전 단계(Shift-Left, Fail-Closed)에서 UDT 데이터 계약을 강제합니다. 

그러나 배포 사후 런타임 환경에서 실제로 전송되는 NBIRTH 페이로드가 공인된 스키마 계약과 일치하는지, 비인가 수정을 거친 장비가 유입되었는지, 특정 노드가 장시간 침묵(Staleness) 상태인지, 전사 네임스페이스의 스키마 준수율(Conformance Rate)이 어느 수준인지를 실시간으로 모니터링할 수 있는 관측 체계가 요구됩니다. 

이 설계는 두 가지 거버넌스 원칙을 바탕으로 합니다. 첫째, 거버넌스는 관측할 수 있어야 하며 보이지 않는 규칙은 지켜지지 않습니다. 둘째, OT 환경에서는 런타임에 차단하기보다 관측을 우선합니다. 현장 OT 가동률 최우선 원칙에 따라, 런타임 관측은 실제 제어 및 텔레메트리 트래픽을 인라인 차단하지 않고 순수 수동 감시(Passive Observation)로 동작해야 합니다.

## 2. 아키텍처 결정 (Decision)
1. **순수 수동 관측 (Detect-Only / Non-Invasive)**:
   - `spBv1.0/#` 토픽을 수동 구독(Passive Subscription)하여 트래픽을 모니터링합니다.
   - 데이터 재발행, 강제 드롭, DLQ 라우팅을 하지 않으며, 현장 OT 데이터 흐름에 일체의 간섭이나 중단을 유발하지 않습니다 (감사 로그, 이벤트 알림, 거버넌스 건전성 메트릭만 산출).
2. **스키마 드리프트 대조 메커니즘**:
   - `TemplateAdapter`로 NBIRTH의 `_types_/<ref>`에서 실제 관측된 UDT 정의(`observed UdtDefinition`)를 추출하고, 중앙 레지스트리의 최신 정본(`DefinitionStore.latest`)과 대조합니다.
   - 편차 유형 5종 분류:
     - `UNREGISTERED`: 레지스트리에 등록되지 않은 신규 스키마.
     - `VERSION_DRIFT`: 버전 번호 불일치.
     - `UNKNOWN_MEMBER`: 정본에 정의되지 않은 신규 멤버 관측.
     - `MISSING_MEMBER`: 정본에 선언된 필수 멤버 누락.
     - `TYPE_DRIFT`: 공통 멤버의 데이터 타입 불일치.
   - `DriftKind` 열거형에는 아래 시간 차원을 다루는 여섯 번째 값 `STALE`이 포함됩니다. 위 5종 스키마 드리프트는 `CompatMode` 호환성 판정이 아니라 원시 편차(raw deviation)를 그대로 분류한 값입니다.
3. **시간 차원 활성도 추적 (`LivenessTracker`)**:
   - 노드별 마지막 통신 시각을 기록하며, Clock 주입으로 결정론적 단위 테스트를 지원합니다.
   - 노드가 NDEATH 상태가 아니고 `now - lastSeen`이 설정된 임계 시간을 엄격히 초과하면 `STALE` 상태로 판정합니다.
   - NDEATH를 수신하면 `markDeath`로 추적을 일시 중지하고, 재기동(rebirth) 등 신규 메시지를 수신하면 `markSeen`으로 추적을 복원합니다.
4. **전사 거버넌스 건전성 지표 (`GovernanceHealth`) 산출**:
   - 전체 노드 수, 적합 노드 수, 고유 노드(distinct nodes) 기준 네임스페이스 적합률(Conformance Rate), 드리프트 유형별 건수, 침묵(Stale) 노드 수를 실시간 스냅샷 메트릭으로 집계합니다.

## 3. 결과 및 영향 (Consequences)
- **폐루프(Closed Loop) 거버넌스 완성**: 런타임에서 거버넌스를 관측할 수 있게 되며, 배포 전 CI 게이트(ADR-0007)와 배포 후 런타임 관측(본 ADR)이 결합해 정책 수립-강제-검증의 전체 거버넌스 피드백 루프를 완결합니다.
- **ADR-0009(`ContractValidator`, Kafka Egress 게이트)와의 역할 분담**:
  - ADR-0009: Kafka로 향하는 데이터 평면 게이트로, 호출자가 전달한 고정 `UdtDefinition` 계약을 기준으로 검증하며 ADR-0007의 `CompatMode` 판정을 재사용하지 않습니다. 위반 메시지는 메인 토픽으로 보내지 않고 DLQ로 라우팅합니다.
  - 본 ADR: 전체 UNS를 대상으로 하는 수동·비차단 관측 평면입니다. 중앙 정본인 `DefinitionStore.latest`와 대조해 `VERSION_DRIFT`, `UNREGISTERED`, 시간 차원의 `STALE`을 추가로 감지하고, 전사 건전성 지표와 감사 기록을 산출합니다.
- **구현 제약 사항**:
  - **감지 전용(Detect-Only)**: 메시지 차단, DLQ 라우팅, OT 데이터 드롭은 하지 않습니다.
  - **노드 단위 관측**: group/edge 노드 수준만 추적하며, 하위 디바이스(device) 수준은 다루지 않습니다.
  - **NDATA 값 드리프트 제외**: 관측 스키마는 NBIRTH에서만 추출하며, NDATA는 활성도(liveness) 표시에만 사용합니다. NDATA 내부의 개별 메트릭 값 수준 드리프트는 본 사양의 범위에 포함되지 않습니다.
  - **단일 프로세스 PoC 및 스레드 동기화 제약**: 분산·고가용성(HA) 구성을 지원하지 않는 단일 프로세스 PoC입니다. 감사(audit) 컬렉션과 활성도(liveness) 컬렉션은 동기화되어 있지 않아 Paho 콜백 스레드가 기록하는 동안 호출자 스레드의 `report()`가 읽는 구조이며, 순차 데모에서는 안전하지만 동시성 안전 컬렉션은 범위 밖입니다.
  - **레지스트리 의존성**: 독립된 원천 정본을 따로 두지 않고 ADR-0007 레지스트리를 재사용합니다.
  - **테스트 범위**: `drift` 패키지는 단위 테스트(`GovernanceHealthTest`, `LivenessTrackerTest`, `SchemaDriftDetectorTest`)로 검증하지만, `DriftMonitor` 셸은 단위 테스트 없이 라이브 HiveMQ 데모로 검증합니다.

## 4. 관련 자산 및 링크
- 소스 코드: [`src/main/java/yggdrasil/sparkplug/drift/`](../../src/main/java/yggdrasil/sparkplug/drift/)
- 데몬 및 라이브 데모: [`src/main/java/yggdrasil/sparkplug/DriftMonitor.java`](../../src/main/java/yggdrasil/sparkplug/DriftMonitor.java), [`DriftMonitorDemo.java`](../../src/main/java/yggdrasil/sparkplug/DriftMonitorDemo.java)
- 연계 문서: ADR-0007 (스키마 레지스트리 게이트), ADR-0009 (Kafka 브리지 / Kafka Egress DLQ 게이트)
