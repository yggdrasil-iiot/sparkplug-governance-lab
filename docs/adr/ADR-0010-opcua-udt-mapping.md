# ADR-0010 — OPC UA 정보 모델의 Sparkplug UDT 매핑 거버넌스 및 손실 원장(Loss Ledger)

- 상태: **Accepted (개념 검증 PoC)**
- 일자: 2026-06-10
- 관계: ADR-0007 레지스트리를 UDT 권위로 활용, ADR-0008(#608/#607/#603) 스키마 분리(Definition) 및 경량 코덱을 전송 계층으로 재사용. ADR-0005(UDT SemVer) 사양 준수. 네임스페이스 표준(`namespace-standard.md` §2 ISA-95, §5 UDT) 반영 및 상호 참조. 소스 코드: `src/.../opcua/`, 데모: `OpcUaUdtBridgeDemo.java`.

## 1. 배경 및 맥락 (Context)
전사 UNS 아키텍처에서 현장의 풍부한 OT 의미론을 온전하게 전달하기 위해서는 OPC UA **정보 모델**(ObjectType 단일 상속 + `HasInterface` 다중 상속 + NodeId 식별자 + EURange/EngineeringUnits 메타데이터 + 32비트 StatusCode + 100ns/1601 에포크 DateTime)을 Sparkplug **UDT**(상속이 배제된 평탄한 템플릿, 엣지 로컬 정수 별칭, 밀리초/1970 에포크 DateTime, 3단계 품질 상태)로 변환해야 합니다.

두 타입 시스템 간의 구조적 표현력 차이로 인해 이 변환 과정은 필연적으로 **손실(Lossy)**을 수반합니다. 대다수 Sparkplug/UNS 실무자는 IT/MQTT 영역 출신이어서 OPC UA 타입 시스템을 직접 다루지 않습니다. 이 결정은 가장 까다로운 OT↔IT 접점을 **동작하는 코드와 명시적 손실 원장(`LossLedger`)**으로 관리하며, 결정론적 평탄화 규칙을 비롯한 엔지니어링 표준을 수립합니다.

본 PoC는 Eclipse Milo 기반의 실시간 Browse → `OpcUaTypeMapper` → `UdtDefinition` 및 `LossLedger` 도출 → ADR-0008 #608 방식의 Retained Definition 발행 및 경량 NDATA 전송 → 소비자 측 정형 뷰 복원 및 부가 채널(Side-channel) 데이터 추출 전 과정을 실시간으로 실증합니다(데모 종료 코드 0).

## 2. 아키텍처 결정 (Decision)

### 2.1 손실 경계의 1급 산출물화 (Loss Ledger)
- 데이터 타입 매핑 엔진(`UaDataTypeMapper`)은 각 멤버 변수별로 **LossClass**(CLEAN, PRECISION_LOSS, TYPE_IDENTITY_LOSS, SIDE_CHANNEL_REQUIRED)를 분류하고 `LossLedger`로 집계합니다. `UaDataType`은 OPC UA 내장 DataType 중 대표 11종(`Boolean`, `Int32`, `UInt32`, `Int64`, `Float`, `Double`, `String`, `DateTime`, `Guid`, `LocalizedText`, `StatusCode`)과 `UNKNOWN`을 다루며, 이 범위로 4가지 `LossClass`를 모두 포괄합니다. 데모는 멤버별 손실 원장과 함께 `"N members: X clean / Y side-channel preserved / Z type-identity lost"` 형식의 요약을 출력해 손실 경계를 눈에 보이는 산출물로 남깁니다(데모 모델 기준 `9 members: 8 clean / 1 side-channel preserved / 0 type-identity lost`).
- **무손실 데이터의 부가 채널(Side-channel) 병행 보존**:
  - `ua_statuscode`(UInt32): 32비트 원시 StatusCode를 그대로 보존합니다. Sparkplug 품질 압축 변환(#603)에서 GOOD으로 처리된 Uncertain 상태라도 부가 채널의 심각도(Severity) 비트에서 복원할 수 있습니다. 데모는 부가 채널 멤버마다 16진수 원시 `ua_statuscode`, 심각도 이름, 품질 변환 결과를 함께 출력하며, 실제 상태는 `ua_statuscode`에 있음을 명시합니다.
  - `ua_ticks`(Int64): DateTime의 100ns/1601 에포크 틱을 원본 그대로 보존합니다. Sparkplug의 밀리초/1970 에포크 표현은 10,000배의 정밀도와 원래 에포크 기준을 잃으므로, 이벤트 순서(sequence-of-events)와 밀리초 미만 정밀도를 이 틱 값에서 복원합니다.
- 부가 채널은 기존 ADR-0008 `ThinCodec`의 시그니처와 테스트를 전혀 건드리지 않고, 별도의 순수 코덱인 `OpcUaThinCodec`이 확장 PropertySet으로 구성합니다.

### 2.2 결정론적 평탄화 규칙 (`TypeFlattener`)
멤버 정렬 순서는 다음과 같이 결정론적으로 정해지며, 이 순서가 곧 메트릭 별칭(Alias) 할당(ADR-0008의 `alias = i + 1`)의 입력이 됩니다:
1. 대상(Target) 자체 멤버 (선언 순서)
2. 상위 타입(Supertype) 체인의 자체 멤버 (상향 탐색)
3. `HasInterface` 순서대로 연결된 각 인터페이스의 멤버 (인터페이스 상위 타입 체인 포함)
- **서브타입 오버라이드 (Most-Derived 우선)**: 파생 타입과 상위 타입에 같은 이름의 멤버가 있으면 가장 최하위 파생 선언의 타입과 엔지니어링 정보를 채택합니다(위치는 고정). 출처(Provenance)에는 OWN과 SUPERTYPE을 모두 기록하며, **충돌(`Conflict`)로 간주하지 않습니다.**
- **인터페이스 중복 제거 (Dedup) 및 충돌 해결**: 복수의 인터페이스가 같은 이름과 같은 타입의 멤버를 선언하면 단일 `FlatMember`로 통합하고 출처에 양쪽 INTERFACE를 모두 기록합니다. 타입이 다르면 `Conflict`를 명시적으로 기록하고 결정론적 폴백(최초 등장 항목 채택)을 적용하며, 충돌 항목을 누락하지 않습니다.
- **타입 자체 멤버 우선**: ObjectType 고유 멤버와 인터페이스 멤버 간에 이름이 겹치면 고유 멤버를 우선 채택합니다(OWN이나 SUPERTYPE이 관여하면 충돌이 아니라 오버라이드로 처리합니다).

### 2.3 차세대 Sparkplug 표준화(#608/#607/#603) 매핑 정렬
- #608 Definition: OPC UA가 TypeDefinition을 인스턴스와 분리 발행하는 구조와 동형으로 정렬합니다. ADR-0007 레지스트리가 정의의 권위를 맡고, Retained Definition이 전송 계층의 기준(wire truth)이 됩니다.
- #607 PropertySet: Sparkplug의 `engUnit`/`engLow`/`engHigh` 메타데이터를 OPC UA의 `EngineeringUnits`(EUInformation) 및 `EURange`와 대응시킵니다.
- #603 Quality: OPC UA의 StatusCode 심각도를 Sparkplug 3단계 품질 상태(GOOD, STALE, BAD)로 **손실 압축 변환**합니다(세부 제약은 3절 참조).

### 2.4 별칭 할당 정책 (별칭 = 평탄화 순서)
별칭(Alias)은 결정론적 평탄화 순서에 따라 `i + 1`로 부여하며, 이는 ADR-0008의 `DefinitionCodec.aliasOf`와 동형이고 왕복(round-trip) 검증을 마쳤습니다. 별칭은 단일 BIRTH 범위 안에서만 유효한 엣지 로컬 식별자이며, 이식 가능한 NodeId가 아닙니다. 따라서 별칭 안정성은 정확성 불변식(correctness invariant)이 아니라 거버넌스 정책입니다(rebirth를 놓친 채 캐시를 유지하는 소비자를 보호하고 히스토리안 키를 안정적으로 유지하기 위한 정책).

## 3. 기술적 제약 사항 및 향후 과제 (Scope Limitations)
- **다이아몬드 상속 순회 제한 (PoC 범위 외, 문서화)**: `TypeFlattener`는 노드 방문 집합(Visited-set)을 유지하지 않습니다. 같은 노드가 두 인터페이스 경로(다이아몬드)로 중복 참조되면 두 번 순회되어 출처(Provenance)가 중복되거나 가짜 충돌(Spurious Conflict)이 보고될 수 있습니다. OPC UA 타입 그래프는 비순환이므로 무한 루프나 크래시는 발생하지 않습니다. 현재 PoC 모델에서는 이 경우가 나타나지 않으며, 노드별 방문 집합과 출처 병합을 도입하는 일반 해법은 PoC 범위에서 제외했습니다.
- **다중 서버 환경의 별칭 네임스페이스 격리 (설계만 기록, 범위 외)**: 단일 엣지 아래 복수의 OPC UA 서버를 집계하면 각 서버가 같은 별칭을 발행해 엣지 범위 고유성을 위반합니다. 중앙 레지스트리가 소스별로 별칭 공간을 분리해야 하며, 서버 2대 구성이 필요하므로 이 문서에서는 설계 방향으로만 기록합니다.
- **BIRTH 시점 정의 동결 간극**: BIRTH 시점에 ObjectType 전체를 Browse해 멤버 목록을 동결합니다. 실제 OPC UA 주소 공간은 동적으로 변하므로, BIRTH 이후 새로 나타나는 멤버는 rebirth로 재선언해야 하며 이는 BIRTH 폭주(BIRTH storm)를 악화시킬 수 있습니다. 이 PoC는 단발성 Browse→동결만 구현합니다.
- **실무에서의 인터페이스 다중 상속 비중**: OPC UA Part 3은 ObjectType에 단일 상속 의미론만 정의하며, 다중 상속은 1.04에 도입된 `HasInterface`(및 `HasAddIn`)로만 일어납니다. Machinery(OPC 40001)와 DI(OPC 10000-100)의 명판(`IVendorNameplateType`/`ITagNameplateType`)이 모두 인터페이스로 정의되므로, 정보 모델이 풍부한 서버에서는 인터페이스 평탄화가 사실상 기본 요건입니다. 반대로 Kepware 방식의 평탄한 태그 서버에는 ObjectType 자체가 없어 ObjectType→UDT 매핑이 성립하지 않으므로 범위에서 제외합니다.
- **`Uncertain`→`GOOD` 변환의 의미론적 손실**: 일반 `Uncertain` 상태는 품질 압축 변환 시 `GOOD`으로 처리되며(손실 발생), `UncertainLastUsableValue` 계열 코드만 `STALE`로 매핑됩니다. **`Uncertain` ≢ `STALE`**이며, 둘을 동일시하면 히스토리안이 제시간에 도착한 정상 시점 값을 오래된 데이터(stale)로 오독하게 됩니다. 무손실 원본 상태는 항상 `ua_statuscode` 부가 채널에 있으므로, 정확한 현장 진단이 필요한 소비자는 반드시 `ua_statuscode`를 조회해야 하며 데모에서도 심각도 비트를 디코딩해 이를 확인합니다.
- **기타 비목표(Non-goals)**: 평탄한 태그 서버의 폴더 브라우징, RBE ↔ OPC UA 구독(Subscription) 정합(현재 폴링만 구현), 다중 서버 간 단일 `seq` 직렬화, `ModellingRule` 강제 적용(메타데이터 보존만 지원), 중첩 구조체(nested Structure)의 중첩 UDT 매핑, 25개 내장 DataType 전체 지원(대표 11종으로 4가지 `LossClass`를 모두 포괄), 오류 처리·재연결·고가용성(HA).

## 4. 결과 및 영향 (Consequences)
- **OT 정보 모델의 투명한 거버넌스 확립**: OPC UA 타입 시스템(상속, 인터페이스 다중 상속, NodeId, EURange, StatusCode)을 평탄화해 UDT로 매핑하고 손실 경계를 수치로 보고하는 동작 코드를 확보함으로써, OT 정보 모델 거버넌스를 설계 문서가 아닌 동작 증명으로 입증했습니다. ADR-0007(권위 레지스트리)과 ADR-0008(#608/#607/#603)을 그대로 재사용해 기존 ADR 시리즈와 일관성을 유지합니다.
- **검증의 헤르메틱성(Hermeticity)**: 순수 코어(`UaDataTypeMapper`/`TypeFlattener`/`OpcUaTypeMapper`/`LossLedger`/`OpcUaThinCodec`)는 서버 없이 단위 테스트(TDD)로 검증하고, 실시간 셸(`OpcUaBrowser`/`OpcUaInstanceReader`/데모)은 같은 코드를 Milo 기반 실제 OPC UA 서버와 연동해 검증하도록 분리했습니다. 외부 서비스 의존 없이 100% 재현 가능한 테스트 스위트를 구성했으며, 픽스처로 재현하기 어려운 충돌 사례도 단위 테스트로 검증합니다.
- **손실 경계의 명시적 문서화**: 다이아몬드 순회, 다중 서버 별칭, BIRTH 동결, `Uncertain` 품질 변환 등 모든 제약을 숨기지 않고 명시적으로 기록하는 원칙을 적용했습니다.

## 5. 관련 자산 및 링크
- 소스 코드 (순수 코어 + 실시간 셸): [`src/main/java/yggdrasil/sparkplug/opcua/`](../../src/main/java/yggdrasil/sparkplug/opcua/)
- 라이브 데모: [`src/main/java/yggdrasil/sparkplug/OpcUaUdtBridgeDemo.java`](../../src/main/java/yggdrasil/sparkplug/OpcUaUdtBridgeDemo.java)
- 시뮬레이터: [`opcua-sim-server.py`](../../opcua-sim-server.py)
- 연계 문서: ADR-0005 (UDT 버전 관리 / UDT SemVer), ADR-0007 (스키마 레지스트리 / 레지스트리 게이트), ADR-0008 (스키마-데이터 분리 / #608/#607/#603), [namespace-standard §2/§5](../namespace-standard.md)
