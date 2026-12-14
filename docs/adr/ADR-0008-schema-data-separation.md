# ADR-0008 — 스키마와 데이터의 분리(#608) 및 메타데이터·품질 거버넌스(#607/#603) (Sparkplug 4.0 프로토타입)

- 상태: **Accepted (개념 검증 프로토타입)**
- 일자: 2026-06-10
- 관계: ADR-0007 레지스트리를 외부 스키마 권위(#608)로 연계. ADR-0002 Retained 상태 증명 패턴 적용. 소스 코드: `src/.../spb40/`, 데모: `Spb40Demo.java`.

## 1. 배경 및 맥락 (Context)
Sparkplug 4.0 표준화 논의(eclipse-sparkplug/sparkplug #599–#610, 2026-05)는 OPC UA 의미론과의 정렬을 지향하고 있으며, 핵심 축은 세 가지입니다:
1. **[#608](https://github.com/eclipse-sparkplug/sparkplug/issues/608) Definition (스키마와 데이터의 분리)**
2. **[#607](https://github.com/eclipse-sparkplug/sparkplug/issues/607) Payload Properties (엔지니어링 단위 등 페이로드 레벨 메타데이터 선언)**
3. **[#603](https://github.com/eclipse-sparkplug/sparkplug/issues/603) Qualities (확장된 메트릭별 데이터 품질 명시)**

이는 산업 OT 정보 모델 거버넌스의 필요성이 표준 사양 레벨에서 공인되는 흐름입니다. 본 ADR은 이러한 차세대 표준 개념을 동작 코드로 사전 실증하는 것을 목적으로 합니다.

## 2. 프로토타입 범위 및 제약 명시
Sparkplug 4.0은 아직 **미출시(unreleased)** 상태의 표준화 진행 중인 규격으로, 최종 와이어 포맷이 확정되지 않았습니다. 본 구현은 Sparkplug 3.0의 기본 프리미티브(Template 및 PropertySet)를 조합하여 차세대 개념을 모사한 **개념 검증 프로토타입(PoC)** 이며, 정식 사양 구현체가 아니고 최종 4.0 와이어 포맷은 달라질 수 있습니다. 이 제약은 데모 배너와 본 문서에 함께 명시합니다.

## 3. 아키텍처 결정 (Decision)
1. **스키마 분리 및 Retained 단일 발행 (#608)**:
   - 대규모 UDT 정의를 매 NBIRTH마다 전체 인라인으로 전송하지 않고, 중앙 레지스트리(단일 출처, ADR-0007)에서 만든 정의(Definition)를 `spBv1.0/{group}/DEFINITION/{edge}/{ref}` 토픽에 **Retained 1회** 발행합니다.
   - 데이터 페이로드는 얇은 스키마 참조(`schemaRef`, 예: `Motor@1.1.0`)만을 탑재합니다. 소비자는 접속 시 Retained Definition을 1회 학습(Learn)하여 스키마를 구성합니다(ADR-0002의 접속 시점 상태 복원 패턴과 같은 구조입니다).
2. **결정론적 메트릭 별칭(Alias) 부여 규칙**:
   - ADR-0007 `UdtDefinition`의 불변 멤버 순서에 따라 `alias = i + 1`을 결정론적으로 도출하므로, 와이어상에 별칭 매핑 테이블을 중복 전송할 필요 없이 양측이 똑같이 복원합니다.
3. **메타데이터 계약 선언 (#607)**:
   - 멤버 엔지니어링 단위(`engUnit`)를 Definition의 PropertySet에 공식 선언합니다.
4. **품질 상태 코드 압축 변환 (#603)**:
   - 경량 메트릭에 `quality` 프로퍼티(StatusCode에 준하는 GOOD/STALE/BAD 3단계)를 부여하여, 소비자가 BAD/STALE/누락 상태를 감지하고 거버넌스 위반으로 표시·격리할 수 있도록 지원합니다.
5. **Birth 메시지 폭풍(Thundering Herd) 완화**:
   - 스키마가 Birth 경로에서 분리되면서 재접속·재발행(rebirth) NBIRTH가 경량화됩니다. 브로커 재기동으로 모든 노드가 한꺼번에 re-BIRTH를 발행하는 thundering-herd 문제에 직접 대응하며, NBIRTH 대역폭이 대폭 절감됩니다(실측: 인라인 타입 **328 B** vs `schemaRef` 경량화 **162 B**, 회당 166 B 절감).

```mermaid
sequenceDiagram
    participant R as Schema Registry (authority)
    participant E as Edge Node
    participant B as HiveMQ (retained)
    participant C as Consumer
    R->>E: build Definition (Motor@1.1.0)
    E->>B: DEFINITION - retained, published once
    E->>B: thin NBIRTH - schemaRef + alias-only (162 B vs 328 B inline)
    E->>B: NDATA - alias-only (RBE)
    B->>C: retained DEFINITION, learn() = NEW
    B->>C: duplicate DEFINITION, learn() = UNCHANGED (idempotent)
    B->>C: thin NBIRTH/NDATA, resolved via schemaRef
```

### 와이어 동작 관찰 사항 (#608 참고)
- **Retained Definition 중복 전달과 멱등 학습**: 소비자가 실시간 구독을 유지하면서 동시에 Retained 복사본을 받으면 같은 세션에서 Retained Definition이 두 번 전달됩니다(구독 시 Retained 전달 + 실시간 발행). 따라서 소비자 측 스키마 학습은 **멱등(idempotent)** 해야 합니다. `SchemaResolver.learn()`은 `LearnResult`로 `LEARNED_NEW`, `UNCHANGED`, `REDEFINED` 중 하나를 반환합니다:
  - `LEARNED_NEW` — 처음 받는 `ref@version` 정의를 새로 학습합니다.
  - `UNCHANGED` — 같은 `ref@version`에 내용이 동일한 정상 중복 사례(Retained 재전달이나 재발행)로, 멱등 무동작(no-op)으로 무시합니다.
  - `REDEFINED` — 같은 `ref@version`인데 내용이 다른 **불변성 위반**입니다. 조용히 덮어쓰지 않고 원래 정의를 유지하며(최초 정의 우선), 소비자가 DEFINITION 재정의를 불변성 위반으로 거부했다는 로그를 출력해 거버넌스 신호로 남깁니다.
- **Config ID vs 버전 참조(`name@semver`)**: 업스트림 이슈 `eclipse-sparkplug/sparkplug#608`([#608](https://github.com/eclipse-sparkplug/sparkplug/issues/608), Definition Message, 2026-05-27 개설)에는 정의가 바뀔 때마다 갱신하고 모든 BIRTH/DEATH/DATA 메시지에 반드시 포함해야 하는 **Config ID**가 제안돼 있습니다. 본 프로토타입은 대신 버전 참조(`name@semver`)를 사용합니다. Config ID로 정의 변경 여부는 적은 비용으로 탐지할 수 있지만 무엇이 바뀌었는지는 알 수 없습니다. 버전 참조를 쓰면 재정의 불일치 처리를 외부 스키마 권위와 연계할 수 있고, ADR-0007의 호환성 검사도 가능해집니다.

## 4. 결과 및 영향 (Consequences)
- **정보 모델 거버넌스 정립**: 스키마 권위(레지스트리), 메타데이터 계약(`engUnit`), 런타임 품질 플래그(`quality`)가 일관된 데이터 파이프라인의 핵심 요소로 편입되며, 소비자 측 스키마 해석과 검증까지 동작 코드로 구현했습니다.
- **OPC UA 매핑 시 손실 한계 명시**: Sparkplug의 3단계 품질 상태는 32비트 OPC UA StatusCode의 압축 변환이며, Uncertain은 STALE과 같지 않습니다. 무손실 보존이 필요할 때는 StatusCode 원시 값을 UInt32 프로퍼티로 그대로 싣습니다. 또한 `engUnit`과 `EURange`는 Template Parameters가 아니라 메트릭 PropertySets에 매핑합니다(ADR-0010 참고).
- **한계점 (PoC 범위)**: 노드 레벨 UDT만 대상으로 삼아 코드에서 NBIRTH와 NDATA만 발행합니다(DBIRTH와 디바이스 메시지는 다루지 않습니다). 전체 멤버 발행만 지원하며, 런타임 드리프트 승인(동적 런타임 스키마 진화 승인 엔진)은 구현하지 않고 후속 과제로 남깁니다. 아울러 최종 Sparkplug 4.0 와이어 포맷은 본 프로토타입과 달라질 수 있습니다.

## 5. 관련 자산 및 링크
- 소스 코드: [`src/main/java/yggdrasil/sparkplug/spb40/`](../../src/main/java/yggdrasil/sparkplug/spb40/)
- 라이브 데모: [`src/main/java/yggdrasil/sparkplug/Spb40Demo.java`](../../src/main/java/yggdrasil/sparkplug/Spb40Demo.java)
- 선행 ADR: ADR-0002 (접속 시점 상태 복원 / 늦게 합류한 소비자), ADR-0007 (스키마 레지스트리 게이트)
- 참조하는 ADR: ADR-0010 (OPC UA to UDT 사상 — 본 ADR의 Definition·경량 코덱 재사용)
