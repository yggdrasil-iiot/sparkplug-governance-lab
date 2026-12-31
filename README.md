# sparkplug-governance-lab

[![governance-ci](https://github.com/yggdrasil-iiot/sparkplug-governance-lab/actions/workflows/governance-ci.yml/badge.svg)](https://github.com/yggdrasil-iiot/sparkplug-governance-lab/actions/workflows/governance-ci.yml)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache_2.0-blue.svg)](LICENSE)
![Java](https://img.shields.io/badge/Java-17-orange?logo=openjdk&logoColor=white)
![Sparkplug B](https://img.shields.io/badge/Sparkplug_B-Eclipse_Tahu_1.0.14-brightgreen)
![Tests](https://img.shields.io/badge/tests-730-brightgreen)
![Status: proof of concept](https://img.shields.io/badge/status-proof--of--concept-orange)

산업 IoT(IIoT) 및 스마트 제조 환경에서 **Sparkplug B 프로토콜과 통합 네임스페이스(Unified Namespace, UNS)**를 연계할 때 발생하는 아키텍처 거버넌스 공백을 규명하고, 이를 코드로 강제(Enforce)하기 위해 구축된 **실증 엔지니어링 랩(Reference Architecture Lab)**입니다.

Eclipse Tahu 1.0.14, Eclipse Paho, HiveMQ CE 기반의 순수 프리미티브를 바탕으로 엣지 노드(EoN)와 호스트 애플리케이션 양단을 직접 구현하였으며, 스키마 진화, 2계층 제어 명령 인가(Bifrost의 Heimdall로 이전됨; 이 저장소에는 이전 전 데모만 `legacy/pre-bifrost/`에 보존), 지연 접속 시 상태 복원(State-on-Connect), 이기종(OPC UA / Kafka) 데이터 파이프라인 무손실 연계 등 현업의 핵심 난제를 분석하고 해법을 제시합니다.

> [!WARNING]
> **Sparkplug 4.0 스키마-데이터 분리 프로토타입 안내**:  
> 본 저장소의 `spb40` 모듈은 Sparkplug 4.0에서 논의 중인 스키마-데이터 분리 개념을 Sparkplug 3.0 기본 프리미티브(Template 및 PropertySet) 위에서 모사한 개념 검증 프로토타입(PoC)입니다. Sparkplug 4.0은 아직 표준화가 진행 중인 미확정 규격이며 와이어 포맷이 확정되지 않았으므로 정식 사양 구현체가 아님을 명시합니다. (자세한 배경은 [ADR-0008](docs/adr/ADR-0008-schema-data-separation.md) 참조)

---

## 1. 아키텍처 철학 및 핵심 원칙 (Core Architectural Principles)

본 랩은 현장의 설비 제어망(OT)과 엔터프라이즈 데이터망(IT)이 결합할 때 데이터 무결성과 시스템 안정성을 보장하기 위해 다음 4대 원칙을 시스템 전반의 불변식으로 강제합니다:

1. **폐쇄형 실패 (Fail-Closed)**: 스키마 불일치, 알 수 없는 메트릭, 인가 정책 누락, 허용 범위 초과 등 정의되지 않은 모든 예외 상황에서는 실행을 즉각 차단하고 안전 상태를 유지합니다.
2. **기본 거부 (Deny-by-Default)**: 명시적 화이트리스트에 등록되지 않은 모든 제어 명령(NCMD)과 데이터 등록 요청은 기본적으로 거부됩니다.
3. **사전 검증 후 신뢰 (Verify-Then-Trust)**: 엣지 제어 노드는 상위 브로커나 외부 시스템을 맹신하지 않고, 자신에게 도달한 제어 명령의 유효성과 파라미터 제약조건을 엣지 레벨에서 독립적으로 재인가합니다. 현재 원칙 2(NCMD 기본 거부)와 원칙 3(엣지 재인가)은 Bifrost의 Heimdall에 구현되어 있으며, 이 랩의 루트 모듈은 NCMD를 인가하지 않습니다(이전 전 데모는 `legacy/pre-bifrost/`에 있습니다).
4. **단일 진실 원천 (Single Source of Truth, SSOT)**: 런타임에 회선(Wire)으로 유통되는 페이로드는 현상에 불과하며, 데이터 계약과 정책의 유효성은 레지스트리의 버전화된 정의를 기준으로 엄격히 판정합니다.

---

## 2. 핵심 거버넌스 라이프사이클 (Governance Lifecycle)

> **"배포 전 검증 게이트(Pre-deploy Gate)가 거버넌스 루프를 열고, 런타임 드리프트 감지(Runtime Drift Detection)가 이를 닫아 완성합니다."**

```mermaid
flowchart LR
    GATE["SchemaGate<br/>pre-deploy, fail-closed"]
    REG[("UDT registry<br/>SemVer<br/>source of truth")]
    EDGE["Edge Node / UNS<br/>NBIRTH / NDATA"]
    DRIFT["DriftMonitor<br/>runtime, detect-only"]
    GATE -->|"admit / reject<br/>breaking change"| REG
    REG -->|"definitions"| EDGE
    EDGE -->|"observed NBIRTH"| DRIFT
    REG -->|"source of truth"| DRIFT
    DRIFT -.->|"drift signal<br/>closes the loop"| GATE
    classDef gov fill:#ddf4ff,stroke:#0969da,color:#1f2328;
    class GATE,REG gov;
```

- **사전 배포 단계 (Shift-Left)**: 엣지 노드 배포 전, `SchemaGate`는 제안된 UDT 정의를 등록된 정의와 비교합니다. 하위 호환성이 깨지면 종료 코드 `1`을 반환하므로(호환되면 `0`, 사용법이나 읽기 오류면 `2`), 이 게이트를 실행하는 CI 단계는 파괴적 변경(Breaking Change)에서 실패합니다. 게이트를 실행하는 파이프라인을 거치는 변경만 막습니다. 이 게이트의 현재 구현은 [Bifrost](https://github.com/yggdrasil-iiot/bifrost)에 있고, 이관 전 데모는 루트 386개 테스트 스위트 밖의 `legacy/pre-bifrost/` 모듈에 있습니다.
- **런타임 관측 단계 (Observability)**: 런타임 모니터(`DriftMonitor`)가 현장에서 실제로 유통되는 NBIRTH 페이로드를 기준 레지스트리와 비교하여 미등록 타입, 버전 불일치, 멤버 드리프트를 상시 감지하고 피드백 루프를 형성합니다.

---

## 3. 전체 시스템 아키텍처 (System Architecture)

![Sparkplug B / UNS 거버넌스 실증 아키텍처 — Bifrost 정책 기반 엣지 제어 명령 재인가 및 관측 데이터 피드백 루프](docs/diagrams/svg/system-architecture.svg)

전체 시스템은 세 가지 상호작용 평면으로 구성됩니다:
- **거버넌스 권위 평면 (Governance Authority Plane)**: 모델 설계 도구(Mimir)에서 제안된 정의를 검증하고, UDT 스키마 및 인가 정책의 활성 버전을 중앙 관리하는 기준 권위체(Bifrost)입니다.
- **엣지 실행 평면 (Runtime Edge Execution Plane)**: HiveMQ 브로커를 거쳐 전달된 NCMD 명령을 엣지 인가 엔진(Heimdall)이 직접 검사하여, 정책에 부합하는 제어만 현장 OPC UA 설비에 반영합니다.
- **데이터 관측 및 엔터프라이즈 연계 평면 (Observation & IT Plane)**: 현장 계측 데이터(NDATA)를 수집하여 통합 네임스페이스(UNS) 및 Kafka로 실시간 스트리밍하며 제어 피드백 루프를 완결합니다.

---

## 4. 엔지니어링 모듈 및 핵심 해결 과제 (Modules & Solutions)

외부 브로커 없이 `mvn test`로 730개 단위 테스트를 실행할 수 있으며 모두 통과합니다. `governance-ci` 워크플로는 모든 풀 리퀘스트에서 이 테스트를 실행합니다.

| 모듈 | 기술적 해결 과제 및 구현 명세 | 관련 ADR |
|------|--------------------------------|----------|
| `schema` | **SemVer 기반 데이터 계약 레지스트리**<br>디스크 기반 UDT 정의 저장소(`DefinitionStore`)와 호환성 모드 정의(`CompatMode`: FORWARD, BACKWARD, FULL, NONE). 모드는 `registry/policy.json`(FORWARD 지정)에서 읽으며, `policy.json`이 없으면 기본값 없이 차단(fail-closed)합니다. 호환성 검사 자체(`CompatibilityChecker`)는 Bifrost와 `legacy/pre-bifrost/`에 있습니다.<br>*(참고: 현재 거버넌스는 [Bifrost](https://github.com/yggdrasil-iiot/bifrost)에 있고 이전 명령/스키마 데모는 루트 386개 테스트 스위트 밖의 별도 `legacy/pre-bifrost/` 모듈에 있습니다.)* | [ADR-0007](docs/adr/ADR-0007-schema-registry-gate.md) |
| `spb40` | **Sparkplug 4.0 스키마-데이터 분리 프로토타입**<br>대규모 IIoT 환경의 대역폭 낭비를 해소하기 위해 제안된 스키마-데이터 분리([#608](https://github.com/eclipse-sparkplug/sparkplug/issues/608)) 실증. 완전한 UDT 정의는 영속(Retained) `DEFINITION` 토픽에 1회만 발행하고, 텔레메트리는 경량 `schemaRef`와 Alias 전용 메트릭만 전송합니다. 멤버별 엔지니어링 단위(`engUnit`, [#607](https://github.com/eclipse-sparkplug/sparkplug/issues/607)) 및 메트릭 품질(`quality`, [#603](https://github.com/eclipse-sparkplug/sparkplug/issues/603)) 속성을 지원합니다.<br>• **실측 결과**: 단일 NBIRTH 기준 **인라인 방식 328 B 대비 경량 분리 방식 162 B로 약 50% 페이로드 크기 절감**. 소비자 측 스키마 학습은 Retained 및 라이브 중복 전달을 멱등하게 처리하며, 동일 schemaRef 재정의는 불변성 위반으로 플래그됩니다. | [ADR-0008](docs/adr/ADR-0008-schema-data-separation.md) |
| `kafka` | **상태 기반 UNS→Kafka 브리지**<br>NBIRTH 상태에서 Alias→Name 매핑 테이블을 복원하고 최신 관측값(LKV)을 누적하여 ISA-95 토픽으로 변환합니다.<br>• **핵심 통찰**: Sparkplug의 RBE(Report by Exception) 최신값 보존은 Kafka의 **로그 압축(Log Compaction)**과 동형(Isomorphic) 대응 관계(키 = 메트릭 정체성)를 이룹니다. 데이터 계약 위반 레코드는 메인 토픽 오염을 방지하기 위해 Dead Letter Queue(DLQ)로 즉시 격리 라우팅됩니다.<br>• **구현 범위**: 계층 인코딩 (A)의 노드 수준 메시지(NBIRTH/NDATA/NDEATH)만 구현하고 테스트했으며, 디바이스 수준 상태 처리는 구현하지 않았고 인코딩 (B)(Muninn 피드)는 범위 밖입니다(네임스페이스 표준 §2.2, 계약 §9). | [ADR-0009](docs/adr/ADR-0009-uns-to-kafka-stateful-bridge.md) |
| `opcua` | **OPC UA 정보 모델 → Sparkplug UDT 매핑 및 손실 원장(Loss Ledger)**<br>Eclipse Milo로 계층적 객체 모델을 브라우징하여 Sparkplug 단일 평면 UDT로 변환합니다. 서브타입 상속 및 `HasInterface` 다중 상속을 출처 메타데이터와 함께 평탄화합니다.<br>• **손실 원장**: OPC UA와 Sparkplug 간 타입 체계 불일치(DateTime 나노초 정밀도, StatusCode 비트 폭, NodeId 등)로 인한 변환 손실을 숨기지 않고 1급 산출물로 기록하며, 정밀 원본은 사이드 채널 프로퍼티(`ua_ticks`, `ua_statuscode`)로 온전히 보존합니다. | [ADR-0010](docs/adr/ADR-0010-opcua-udt-mapping.md) |
| `acl` *(이관됨)* | **NCMD 제어 명령 2계층 심층 인가 (Layered Policy-as-Code)**<br>Sparkplug NCMD 토픽에는 구체적인 명령 이름이 포함되지 않으며 실제 명령 식별자는 페이로드 메트릭 내부에 있습니다([eclipse-sparkplug/sparkplug#600](https://github.com/eclipse-sparkplug/sparkplug/issues/600)). 따라서 MQTT 브로커 수준의 토픽 ACL은 *노드 도달 가능성*만 제어할 수 있으며, 명령별·값별 인가는 페이로드 가시성을 확보한 엣지에서 직접 해야 합니다. 단일 정책 파일(`command-policy.json`)에서 엣지 인가 엔진, 브로커 ACL, CI 린트 게이트를 동시 생성합니다. JVM 내장 OPA/Rego(Wasm via Chicory) 평가를 지원합니다.<br>*(참고: 현재 거버넌스는 [Bifrost](https://github.com/yggdrasil-iiot/bifrost)에 있고 이전 명령/스키마 데모는 루트 386개 테스트 스위트 밖의 별도 `legacy/pre-bifrost/` 모듈에 있습니다.)* | [ADR-0011](docs/adr/ADR-0011-command-authorization.md) |
| `drift` | **런타임 스키마 드리프트 감지 (수동 관측 모니터링)**<br>현장에서 유통되는 실시간 NBIRTH UDT 정의를 레지스트리의 단일 진실 원천(SSOT)과 수동 비교하여 미등록 타입, 버전 불일치, 멤버 변조를 실시간 감지하고 노후화 상태와 건전성 스냅샷을 계산해 로그로 출력하며, 아무것도 발행하지 않습니다. | [ADR-0012](docs/adr/ADR-0012-runtime-drift-detection.md) |
| `uns` | **UNS JSON 출력 브리지 (출력 계약 v1 1차~11차 범위)**<br>Sparkplug B 메시지를 retained JSON 값 메시지로 변환하는 브리지입니다(`src/main/java/yggdrasil/sparkplug/uns/`의 `JsonBridgeCore`, `SessionJudge`, `EdgeProfile`, `JsonValues`, `Publication`과 진입점 `yggdrasil.sparkplug.JsonBridgeMain`).<br>• **토픽과 상태**: 값 메시지는 `uns/v1/{group}/{edge}/{device}/{metricPath}`(노드 메트릭은 `_node`)에 발행하며 `state`(`LIVE`, `STALE`)와 `staleReason`(`NDEATH`, `DDEATH`, `SEQ_GAP`, `DIGEST_MISMATCH`, `MISSING_METADATA`, `BRIDGE_RESTART`, `NOT_IN_BIRTH`)을 포함합니다. 엣지 상태는 `uns/v1/{group}/{edge}/_status/state`, 브리지 생존 여부는 MQTT Will `{"v":1,"online":false}`를 설정한 `uns/v1/_bridge/{bridgeId}`에 발행합니다.<br>• **세션과 순서**: 엣지 프로세스 재시작 시 `bdSeq`가 `0`부터 다시 시작하므로 수락한 `NBIRTH`마다 엣지와 `NBIRTH` 타임스탬프로 `generation`을 엽니다. 짧은 창 안에서 `seq` 중복, 역순, `255`→`0` 순환과 누락(`SEQ_GAP`)을 처리합니다. `SessionJudge`가 각 메시지가 어느 세션에 속하는지 판정하며, 세션이 확실하지 않은 값은 `STALE`(`BRIDGE_RESTART`)로 표시됩니다(계약 §10.10).<br>• **복구와 소멸**: 브리지 재시작 후 기존 retained 값을 `STALE`(`BRIDGE_RESTART`)로 표시하고 HiveMQ Sparkplug Aware Extension의 `$sparkplug/certificates/#`에서 세션을 복구합니다. 새 birth에서 빠진 메트릭은 `STALE`(`NOT_IN_BIRTH`)로 표시한 뒤 `vanishMillis`(기본 60초, `--vanish-millis`로 변경) 후 빈 retained 메시지로 지웁니다. 인증서 NBIRTH를 기다리는 동안 `_status`에 `recovery`(`since`, `overdue`)를 싣고, `recoveryMillis`(기본 30초, `--recovery-millis`로 변경 가능)가 지나도 도착하지 않으면 `overdue`가 `true`인 `_status`를 한 번 다시 발행합니다. 이미 오프라인인 엣지는 제외하며, 이런 엣지에는 `recovery`를 싣지 않고 경보도 발생하지 않습니다. birth 없이 도착한 DATA(오프라인 엣지, 모르는 엣지, DDEATH 이후 디바이스)는 그대로 거부되지만, 복구 중이 아닐 때는 `_status` `counters.dataWithoutBirth`에 계수되고 `_status`가 초당 최대 한 번 재발행됩니다.<br>• **입력 프로필**: `governed`는 `NBIRTH`의 Muninn `governed_definition` SHA-256을 레지스트리 `manifest.json` 파일로 만든 허용 집합과 대조해 `VERIFIED`, `MISMATCH`, `MISSING`, `UNCONFIGURED`로 판정하고 `VERIFIED` 외에는 새 값을 막으며 기존 값을 `STALE`(`DIGEST_MISMATCH`)로 유지합니다(원본 무결성 확인이며 발행자 인증은 아닙니다). `generic`은 결과만 기록하고 막지 않습니다.<br>• **격리와 재검증**: 계약 §6의 선택 항목 두 가지로 둘 다 기본은 꺼져 있으며, `--quarantine`은 차단된 `governed` 엣지가 버렸을 값을 retained 없이 `uns/v1/_quarantine/{group}/{edge}/...`에 `state` `QUARANTINED`로 발행하되 retained 출력은 바꾸지 않고, 프로필 파일의 `"verifyRegistry": true`는 불러올 때와 판정할 때마다 관측한 digest를 마운트된 레지스트리 쌍(`recipe-setpoints.yaml`과 `manifest.json`, Muninn과 같은 규칙)과 대조해 다시 검증하며 쌍이 더는 검증되지 않으면 `MISMATCH`로 판정하고 `_status.definition.registry`를 `FAILED`로 둡니다.<br>• **테스트**: 브로커 없이 실행하는 `uns` 패키지 단위 테스트 599건(`mvn test` 730건 중 일부)과 실제 Muninn 입력 E2E 게이트(`scripts/run-json-bridge-muninn-gate.sh`, 24개 항목, 노드와 `--device` 경로)로 검증합니다.<br>• **결측 사유**: Muninn의 Q-wire v1 계약(명시된 결측값)을 소비해 결측 메트릭에는 정상 값을 발행하지 않고 `"value": null`과 원본 `missing_reason` 문자열을 함께 발행하며, `null`이 아닌데도 `missing_reason`이 있는 메트릭은 값을 버리고 결측으로 발행(fail closed)하며, 계약 사본은 `docs/contracts/upstream/pins.json`에 고정되어 있습니다. | [ADR-0004](docs/adr/ADR-0004-protobuf-opacity-json-bridge.md)<br>[출력 계약](docs/uns-json-bridge-contract.md) |

### OT→IT 엔터프라이즈 데이터 파이프라인

```mermaid
flowchart LR
    SIM["OPC UA server<br/>information model"]
    BROWSE["Milo browse"]
    MAP["OpcUaTypeMapper<br/>+ LossLedger"]
    DEF["retained DEFINITION<br/>+ thin NBIRTH/NDATA"]
    EDGE["Sparkplug Edge"]
    MQTT["HiveMQ (MQTT)"]
    KAFKA[("Kafka<br/>log compaction")]
    SC["side-channel<br/>ua_ticks, ua_statuscode"]
    SIM --> BROWSE --> MAP --> DEF --> EDGE --> MQTT --> KAFKA
    MAP -.->|"verbatim originals"| SC
    SC -.->|"carried in birth"| DEF
```

---

## 5. 프로토콜 특성 검증 및 엣지케이스 실증 랩 (Session Fundamentals)

실제 산업 통신망에서 발생할 수 있는 프로토콜 엣지케이스를 선행 분석하기 위해 독립적으로 구축된 실증 데모군입니다:

- **세션 수명주기 및 시퀀스 정합성 (`SessionDemo`)**: Birth/Death 수명주기 상태 머신, bdSeq(결정적 단조 증가) 및 seq(0~255 순환) 검증, Rebirth 요청 시나리오 검증.
- **지연 참여자(Late-Joiner) 상태 동기화 실험 (`LateJoinerExperiment`, [ADR-0002](docs/adr/ADR-0002-late-joiner-state-on-connect.md))**: 일반 MQTT 브로커와 Sparkplug 인식(Aware) 브로커 환경에서 뒤늦게 접속한 소비자가 최신 설비 상태를 수신하는 과정을 A/B 비교 테스트.
- **기본 호스트 기반 저장 후 전달 (`StateStoreForwardDemo`, [ADR-0001](docs/adr/ADR-0001-primary-host-store-and-forward.md))**: Primary Host 연결 단절 시 엣지 노드의 로컬 버퍼링(Store) 및 세션 재수립 후 순차 전달(Forward) 메커니즘 실증.
- **세션 탈취 플래핑 폭풍 실증 (`StolenSessionDemo`, [ADR-0006](docs/adr/ADR-0006-edge-node-id-uniqueness.md))**: 동일한 Client ID를 가진 두 노드가 동시 접속할 때 발생하는 상호 연결 해제/재접속 무한 루프(Flapping Storm)를 재현하고 식별자 유일성 규칙의 중요성 입증.
- **Protobuf 불투명성 해소 브리지 (`JsonBridgeDemo`, [ADR-0004](docs/adr/ADR-0004-protobuf-opacity-json-bridge.md))**: 출력 계약 v1을 구현한 `uns` 모듈의 MQTT 측 브리지(`SparkplugToJsonBridge`)를 작은 엣지 노드와 함께 `tcp://localhost:1883`에서 띄우는 짧은 실행 예제입니다. 브리지 자체는 4절의 `uns` 모듈입니다.

---

## 6. 빠른 시작 및 빌드 가이드 (Getting Started)

### 환경 요구 사항
- **Java**: OpenJDK 17 이상 (`pom.xml`의 `maven.compiler.release` 17을 대상으로 빌드합니다. `governance-ci` 워크플로는 모든 풀 리퀘스트와 `main` 푸시마다 JDK 17과 JDK 21(Temurin) 두 작업에서 `mvn test`와 레거시 모듈 컴파일을 실행합니다.)
- **Build Tool**: Apache Maven 3.9 이상
- **Container Runtime**: Docker Desktop 또는 Docker Engine (Compose 지원)

### 빌드 및 단위 테스트
```bash
# 1. 로컬 인프라 실행 (HiveMQ CE on :1883 + Kafka KRaft on :9092)
docker compose up -d

# 2. 730개 단위 테스트 실행 (외부 브로커 없이 동작)
mvn test
```

### 인터랙티브 라이브 데모 실행
저장소 루트 디렉토리에서 아래 명령어로 각 데모를 직접 실행할 수 있습니다:

```bash
# Sparkplug 세션 End-to-End 수명주기 동작
mvn -q exec:java -Dexec.mainClass=yggdrasil.sparkplug.SessionDemo

# Sparkplug 4.0 스키마-데이터 분리 프로토타입 실증
mvn -q exec:java -Dexec.mainClass=yggdrasil.sparkplug.Spb40Demo

# 상태 기반 UNS→Kafka 스트리밍 브리지
mvn -q exec:java -Dexec.mainClass=yggdrasil.sparkplug.UnsToKafkaDemo

# 런타임 스키마 드리프트 실시간 감지 데모
mvn -q exec:java -Dexec.mainClass=yggdrasil.sparkplug.DriftMonitorDemo
```

> **OPC UA 연동 데모 안내**:
> `OpcUaUdtBridgeDemo`를 실행하려면 파이썬 기반 OPC UA 시뮬레이터 서버가 사전에 구동되어야 합니다:
> ```bash
> pip install asyncua
> python opcua-sim-server.py
> mvn -q exec:java -Dexec.mainClass=yggdrasil.sparkplug.OpcUaUdtBridgeDemo
> ```

### UNS JSON 브리지 실행

[`hivemq-extensions/README.md`](hivemq-extensions/README.md) 안내대로 확장을 배치해 Aware 브로커를 띄운 뒤 `yggdrasil.sparkplug.JsonBridgeMain`을 실행합니다. 인자는 `[--window-messages=<n>] [--window-millis=<n>] [--vanish-millis=<n>] [--recovery-millis=<n>] [--quarantine] <broker> <group> <bridgeId> [<profiles.json>]`이며(옵션은 모두 어느 위치에나 둘 수 있고 `--window-messages=<n>`은 1..127 정수, `--window-millis=<n>`·`--vanish-millis=<n>`·`--recovery-millis=<n>`은 양수 밀리초, `--quarantine`은 격리 토픽을 켜는 옵션), 프로필 파일을 생략하면 모든 엣지가 `generic`으로 동작하고 잘못된 값이나 알 수 없는 `--` 옵션을 포함한 인자 오류 또는 설정 읽기 오류(레지스트리 쌍이 검증되지 않는 프로필 파일 포함)가 있으면 종료 코드 `2`를 반환합니다.

```bash
docker compose -f docker-compose.yml -f docker-compose.aware.yml up -d
mvn -q exec:java -Dexec.mainClass=yggdrasil.sparkplug.JsonBridgeMain -Dexec.args="tcp://localhost:1883 Line1 lab-bridge"
```

특정 엣지에 `governed` 프로필과 허용 `manifest.json` 목록을 지정하려면 프로필 JSON 파일을 직접 만듭니다. 이 저장소에는 `profiles.json`이 없습니다. `manifests` 경로는 프로필 파일이 있는 디렉터리를 기준으로 읽으며, 사용자가 준비한 레지스트리의 실제 매니페스트를 가리켜야 합니다.

```json
{"edges": {"recipe-edge": {"profile": "governed", "manifests": ["registry/recipe/Line1-Mixer/1.0.0/manifest.json"]}}}
```

위 JSON을 `profiles.json`으로 저장한 뒤 다음과 같이 인자로 전달합니다.

```bash
mvn -q exec:java -Dexec.mainClass=yggdrasil.sparkplug.JsonBridgeMain -Dexec.args="tcp://localhost:1883 Line1 lab-bridge profiles.json"
```

Docker와 `muninn`, `bifrost` 형제 체크아웃이 있으면 실제 Muninn 입력(Bifrost OPC UA 시뮬레이터 → Muninn → HiveMQ CE Aware Extension → 브리지)으로 `scripts/check-json-bridge-muninn.py`의 24개 항목을 검증하는 E2E 게이트를 실행할 수 있습니다. 이 검증을 통과하면 자체 시험(`scripts/check-json-bridge-muninn-selftest.py`)이 기록을 변조한 사본 11건이 모두 실패하는지 확인합니다. 노드 경로(`NDATA`)는 약 4분 걸리며, `--device` 디바이스 경로(`DBIRTH`/`DDATA`)는 60초 타임아웃을 한 번만 기다려 약 1분 덜 걸립니다. 두 경로 모두 2026-12-14에 Windows Docker Desktop과 Linux GitHub Actions(`json-bridge-gate`, `gh workflow run json-bridge-gate.yml`)에서 통과했으며, 이 워크플로는 예약 실행 없이 수동 실행(`workflow_dispatch`)으로만 동작합니다. Muninn이나 Bifrost 변경을 병합하기 전에 그 브랜치를 푸시하고 `muninn_ref`나 `bifrost_ref`로 게이트를 수동 실행해(예: `gh workflow run json-bridge-gate.yml -f muninn_ref=<branch>`) 통과할 때만 병합합니다. 게이트 작업이 취소되지 않으면(통과·실패 모두) `report` 작업이 `report_failure` 불리언 입력(기본값 꺼짐)을 켰을 때만 뒤이어 실행됩니다. 실패하면 `json-bridge-gate: run failed` 제목의 열린 이슈가 있을 때 댓글을 달고 없으면 같은 제목의 이슈를 열며, 여기에는 이벤트, 브랜치, Muninn과 Bifrost ref, 실행 링크와 `json-bridge-gate-logs` 아티팩트 안내가 담깁니다. 통과하면 같은 제목의 열린 이슈가 있을 때 이벤트, 브랜치, Muninn과 Bifrost ref, 실행 링크를 담은 댓글을 달고 이슈를 닫으며, 없으면 아무것도 하지 않습니다. `issues: write` 권한은 `report` 작업에만 주어지고 게이트 작업은 읽기 전용입니다. 상세 절차는 [`docs/reproduce/json-bridge-muninn.md`](docs/reproduce/json-bridge-muninn.md)에 있습니다.

이 게이트는 이제 노드 모드와 `--device` 모드에서 기본으로 서명 경로를 실행하며, Bifrost CLI로 서명된 레시피(`--device` 모드에서는 계층 구조 포함)를 발행하고 비서명 허용 플래그 없이 Muninn을 기동합니다. 11~14단계에서는 `SP-02` 주 호스트 세션 복구(`bdSeq` n→n+1)와 늦게 도착한 `bdSeq` n `NDEATH`를 검증합니다. `--control <name>`은 음성 대조 6건을 실행하며, 각 항목은 Muninn 기동 0회로 거부되어야 합니다. `--unsigned-exception`은 별도 디렉터리에서 비서명 경로를 실행하고 서명이 아닌 별도의 `PASS` 줄을 출력합니다. `scripts/check-json-bridge-fields.py`는 `LIVE` 값과 Sparkplug 샘플을 필드 단위로 조인해 없는 입력 메타데이터를 `MISSING`으로 표시하며, 값을 만들어 내면 실패합니다.

```bash
bash scripts/run-json-bridge-muninn-gate.sh
bash scripts/run-json-bridge-muninn-gate.sh --device
```

<a id="running"></a>

### 이관된 데모 실행 (`CommandAclDemo`, `SchemaGateDemo`)
명령 인가와 스키마 게이트 로직은 Bifrost로 이관되었고, 이관 직전 데모의 실행 가능한 사본은 `legacy/pre-bifrost/`에 있습니다.

> For maintainers arriving from Eclipse Sparkplug issue #600: the standalone `legacy/pre-bifrost/` module preserves the pre-extraction command-authorization and schema-gate demos, with packages renamed to `yggdrasil.sparkplug.legacy`. Current governance development lives in [Bifrost](https://github.com/yggdrasil-iiot/bifrost).

```bash
# From the repository root; required only for CommandAclDemo
docker compose up -d hivemq-ce

cd legacy/pre-bifrost
mvn -q compile exec:java -Dexec.mainClass=yggdrasil.sparkplug.legacy.CommandAclDemo

# No broker required
mvn -q compile exec:java -Dexec.mainClass=yggdrasil.sparkplug.legacy.SchemaGateDemo
```
현재 구현은 bifrost의 [`core/acl`](https://github.com/yggdrasil-iiot/bifrost/tree/main/core/src/main/java/yggdrasil/bifrost/core/acl)(인가 엔진), [`gates/PolicyGate`](https://github.com/yggdrasil-iiot/bifrost/blob/main/gates/src/main/java/yggdrasil/bifrost/gates/PolicyGate.java)(CI 게이트, 구 `CommandPolicyGate`), [`gates/SchemaGate`](https://github.com/yggdrasil-iiot/bifrost/blob/main/gates/src/main/java/yggdrasil/bifrost/gates/SchemaGate.java)에 있습니다.

---

## 7. 엔지니어링 표준 문서 체계 (Documentation Suite)

- [`docs/glossary.md`](docs/glossary.md) — **표준 기술 용어 사전**: 도메인 개념, 데이터 계약, 상태 머신, 통신 프로토콜, 거버넌스 원칙 정의 (단일 진실 원천)
- [`docs/adr/`](docs/adr/README.md) — **아키텍처 결정 레코드 (ADR)**: 핵심 설계 결정 11편의 맥락, 결정 사항, 결과 분석 (한국어 정본과 영문본 제공. 영문본은 모두 2026-12 기준 한국어 정본과 같은 내용이며, 두 판이 다르면 한국어 정본을 기준으로 함)
- [`docs/namespace-standard.md`](docs/namespace-standard.md) — **UNS 네임스페이스 거버넌스 표준 사양서 v0.1**: ISA-95 매핑, 식별자 유일성, 데이터 계약, UDT 버전 관리, 제어 명령 인가 규격 ([영문본](docs/namespace-standard.en.md), 2026-12 개정 반영)
- [`docs/uns-json-bridge-contract.md`](docs/uns-json-bridge-contract.md) — **UNS JSON 출력 브리지 계약 (초안 v1, 2026-12-13)**: `uns/v1` 토픽 구조, `LIVE`/`STALE` 상태와 `staleReason`, `generation`과 `seq` 순서 처리, `governed`/`generic` 프로필, 재시작 복구, 사라진 메트릭 정리 규칙 정의 ([영문판](docs/uns-json-bridge-contract.en.md), [Muninn E2E 재현 절차](docs/reproduce/json-bridge-muninn.md))
- [`docs/diagrams/`](docs/diagrams/README.md) — **다이어그램 자산 및 시각 거버넌스 사양서**: GitHub 다크 모드 가독성을 보장하는 불투명 카드 캔버스 설계 원칙 및 자산 현황
- [Historical design records](docs/design/README.md) — **설계 기록**

---

## 8. 엔지니어링 트레이드오프 및 설계 한계 (Scope & Trade-offs)

1. **PoC 범위 한정**: 단일 브로커, 단일 노드 스케일, JSON 파일 기반 레지스트리를 채택한 PoC 구현입니다. 대규모 엔터프라이즈 분산 환경(분산 레지스트리, 앵커드 활성화 5단 사다리 등)은 상위 프로덕트인 [bifrost](https://github.com/yggdrasil-iiot/bifrost)에서 확장 구현되었습니다.
2. **손실 원장의 솔직한 공개**: OPC UA에서 Sparkplug UDT로의 사상은 프로토콜 본질상 무손실일 수 없습니다. 본 프로젝트는 변환 손실을 은폐하지 않고 `LossLedger`에 정량적으로 기록하고 사이드 채널로 원본을 보존하는 공학적 정직성을 채택하였습니다.
3. **AI 지원과 실측 증적**: 본 랩의 문서 및 구현 일부는 AI의 지원을 받아 작성했습니다. 아키텍처 다이어그램, 벤치마크 수치(페이로드 크기 절감률 등), 라이브 서비스 동작 결과는 `docs/reproduce/`의 일자별 캡처 증적으로 기록되어 있습니다.

---

## 라이선스 (License)

[Apache License 2.0](LICENSE)
