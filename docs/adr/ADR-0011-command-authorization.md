# ADR-0011 — NCMD 제어 명령 인가 및 계층형 정책 코드화(Policy-as-Code)

- 상태: **Accepted**
- 일자: 2026-06-11
- 관계: NCMD 명령 권한 매트릭스를 동작 코드로 강제. 스키마 게이트(ADR-0007)의 폐쇄형 실패(Fail-Closed) CLI 패턴 재사용. Edge Node ID 유일성(ADR-0006) 기반의 신원 책임 분담. 소스 코드: [../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/acl/](../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/acl/), 데모: [../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/CommandAclDemo.java](../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/CommandAclDemo.java). (참고: `acl/` 및 런타임 브리지 코드는 이후 [bifrost](https://github.com/yggdrasil-iiot/bifrost)의 Heimdall 데몬으로 정식 이관됨)

## 1. 배경 및 맥락 (Context)
Sparkplug B 표준 사양에서 NCMD(Node Command) 토픽은 기본적으로 인가 통제가 내장되어 있지 않습니다. 임의의 MQTT 클라이언트가 `spBv1.0/{group}/NCMD/{edge}` 토픽으로 메시지를 발행할 경우, 엣지 노드의 메시지 핸들러가 인증이나 인가 검증 없이 도착한 명령을 그대로 물리 제어기에 전달할 위험이 있습니다.

이를 OT 쓰기 복귀(Writeback, 설정값 변경 등)로 확장할 경우 임의의 주체가 설비에 어떤 값이든 주입할 수 있는 안전 및 거버넌스 공백이 생기므로, 엄격한 명령 실행 권한 인가 체계가 필수적입니다. 이 문제는 [eclipse-sparkplug/sparkplug#600](https://github.com/eclipse-sparkplug/sparkplug/issues/600)("Add support for authorization to CMD messages")에서 제기된 논의와 직접 연결되며, 사양 팀 코멘트에서도 Sparkplug Aware MQTT Server가 이 영역에서 어떤 역할을 맡을 수 있는지 묻고 있습니다.

## 2. 핵심 아키텍처 제약 및 통찰 (Key Architectural Insight)
Sparkplug NCMD 토픽 경로(`spBv1.0/{group}/NCMD/{edge}`)에는 **개별 제어 명령의 이름이 포함되지 않습니다.** 재기동(Reboot), 상태 재보고(Rebirth), 설정값 변경(Setpoint) 등의 모든 명령이 단일 NCMD 토픽을 공유하며, 구체적인 명령의 식별자는 페이로드 내부 메트릭(Metric)에 위치합니다.

따라서 다음과 같은 구조적 귀결이 도출됩니다:
- **브로커 토픽 ACL의 한계**: 표준 MQTT 브로커 레벨의 토픽 ACL은 페이로드 내부를 검사할 수 없으므로 명령별 인가를 구조상 처리할 수 없으며, 특정 클라이언트가 특정 노드에 명령을 보낼 수 있는지 여부(노드 레벨 도달성, All-or-Nothing)만 제어할 수 있습니다.
- **엣지 인가의 필수성**: 명령별(Per-command), 파라미터 값 범위별(Per-value) 세부 인가는 페이로드 가시성이 확보되는 곳에서만 가능하므로, 페이로드를 역직렬화하여 메트릭을 직접 검사하는 엣지 노드에서 집행해야 합니다(Sparkplug 페이로드를 디코딩하는 브로커, 즉 Sparkplug Aware 서버에서도 가능하지만 추가 비용과 부하가 따릅니다).
- **두 계층의 비대체성**: 브로커 계층과 엣지 계층은 서로 다른 질문(누가 노드에 도달할 수 있는가 vs. 어떤 명령과 값을 실행할 수 있는가)에 답하므로 한쪽이 다른 쪽을 대체할 수 없습니다.

```mermaid
flowchart TB
    PUB["Command publisher (any MQTT client)"]
    subgraph BRK["MQTT broker - sees the TOPIC only"]
        ACL["Topic ACL (node-level, all-or-nothing)"]
    end
    subgraph EDGE["Edge node - sees the PAYLOAD"]
        AUTH["CommandAuthorizer (allowlist + value range + type, deny-by-default)"]
        EXEC["execute (ALLOW only)"]
    end
    subgraph POL["Single policy source"]
        GATE["CI lint gate (fail-closed)"]
        P[("command-policy.json (deny-by-default)")]
        PROJ["BrokerAclProjector"]
    end
    PUB -->|"PUBLISH NCMD - topic carries no command name"| ACL
    ACL -->|"payload passes through - broker cannot inspect metrics"| AUTH
    AUTH -->|ALLOW| EXEC
    GATE -->|lint| P
    P --> PROJ
    PROJ -->|"projected ACL: identity to node"| ACL
    P -->|"loaded at edge: per-command / per-value"| AUTH
```

## 3. 아키텍처 결정 (Decision)
단일 정책 원천(`../../legacy/pre-bifrost/registry/command-policy.json`, 실행 가능한 레거시 사본 기준, 기본 거부)을 바탕으로 두 개의 강제 지점과 한 개의 CI 게이트를 구성합니다:

1. **엣지 계층 (페이로드 → 명령·값 심층 인가)**:
   - 순수 로직 엔진인 `CommandAuthorizer`가 명령 실행 전 정책을 대조합니다.
   - 명령 화이트리스트, 파라미터 허용 수치 범위(포함 경계 min/max), 데이터 타입, 대상 장치 일치 여부를 검사하며, 최초 일치(First-match) 및 **기본 거부(Deny-by-Default / Fail-Closed)** 원칙을 집행합니다.
   - 범위가 선언된 규칙에 null 값이나 숫자가 아닌 값이 들어온 경우, 데이터 타입이 불일치하는 경우, 값이 최솟값 미만이거나 최댓값을 초과하는 경우 모두 거부(DENY)합니다. `CommandAuthorizer`는 `principal`을 대조하지 않으며, `command-policy.json`의 `principal` 필드는 브로커 ACL 항목 생성에만 쓰입니다.
   - `GuardedEdgeNode`가 NCMD 핸들러에서 명시적 ALLOW 판정을 받은 명령만을 실제 설비 드라이버로 전달합니다.
2. **브로커 계층 (신원 → 노드 도달성 제어)**:
   - 순수 로직인 `BrokerAclProjector`가 중앙 정책에서 이식 가능한 브로커 ACL 산출물(주체 신원 `principal` → NCMD 토픽 `PUBLISH` 권한)을 생성합니다(정책의 대상 와일드카드 `*`는 MQTT 단일 레벨 와일드카드 `+`로 변환).
   - 이 산출물은 브로커 설정용이며, 본 PoC에서는 실시간 브로커 인가를 직접 집행하지 않습니다.
3. **CI 게이트 계층 (사전 검증)**:
   - `SchemaGate`와 같은 계열인 `CommandPolicyGate` CLI가 시프트-레프트(shift-left) 단계에서 정책 파일의 문법 무결성과 최소 권한 원칙(기본 거부 누락, 규칙 ID 중복, 무의미한 제약 조건, 과도한 `*` 와일드카드 허용 등)을 린트(Lint) 검사하여 결함이 있는 정책의 배포를 차단합니다.
   - 정책 파서(`ObjectMapper`)는 알 수 없는 필드(unknown properties)를 거부합니다.
   - 종료 코드는 통과 시 `0`, 린트 위반 시 `1`, 파싱·I/O 오류(알 수 없는 필드 포함) 시 `2`를 반환합니다(**폐쇄형 실패** — 읽을 수 없는 정책은 절대 통과하지 않습니다).

## 4. 확장 아키텍처: OPA/Rego 기반 인프로세스 WebAssembly 인가
이 절은 추출 이전의 설계와 검증 기록을 담고 있습니다. 현재 거버넌스 개발은 Bifrost로 이관되었으며, 이전 구현은 레거시 모듈에 보존되어 있습니다.

위의 `CommandAuthorizer`는 요청 필드(command / target / value / type)만 대조하는 순수 허용 목록이므로, "현재 주간 교대조 시간대인가", "설비가 지금 어떤 운전 상태인가" 같은 컨텍스트 조건부 인가를 구조상 표현할 수 없습니다. 고 RPM 설정값을 주간 교대조에만 허용하거나 `SafeHold` 명령을 `Execute` 상태에서만 허용하는 것처럼 컨텍스트에 따라 판단이 달라지려면 인가 엔진을 규칙 기반 엔진으로 확장해야 합니다:

- **Rego 정책 외부화**: 인가 판단을 OPA/Rego 정책(`legacy/pre-bifrost/src/main/resources/opa/command_authz.rego`)으로 외부화하여 시간대(`context.hour`)와 설비 상태(`context.state`)를 입력으로 받아 동적 인가를 판단합니다.
- **JVM 내장 WASM 평가**: Rego 정책을 WebAssembly로 컴파일(`opa build -t wasm`)하고, 순수 JVM WASM 런타임인 Chicory로 별도의 외부 OPA 서버나 네트워크 호출 없이 JVM 프로세스 내부에서 인프로세스 평가를 완료합니다(밀리초 미만 지연시간 달성). 커밋된 `.wasm` 바이너리가 있어 `mvn test`가 외부 도구 없이 자체 완결(hermetic) 상태로 실행되며, `SchemaGate`와 같은 CI 동등성 형태를 유지합니다.
- **엔진 공존**: 요청 필드만 검사하는 기존 수작업 구현 `CommandAuthorizer`는 변경 없이 유지하여 기존 NCMD 브리지 소비자의 경로로 남기고, 컨텍스트를 반영한 확장이 필요한 판단은 `OpaCommandAuthorizer`가 맡아 두 엔진이 공존합니다.
- **무결성 검증(퇴역한 CI 잡)**: 과거에는 `policy-wasm` CI 잡이 `.rego` 소스에서 `.wasm` 바이너리를 다시 빌드해 커밋된 바이너리와의 불일치(drift)가 생기면 실패하도록 검증했습니다. 이 랩에서는 퇴역한 `policy-wasm` CI 잡을 더 이상 실행하지 않습니다.
- **향후 과제(본 문서 범위 외)**: 역량 토큰(capability tokens)·mTLS·사전 인가(pre-authorization) 도입과 엣지 강제 지점에 OPA를 연동하는 작업은 범위 밖의 로드맵으로 남겨 둡니다.

## 5. 결과 및 영향 (Consequences)
- **심층 방어(Defense-in-Depth) 체계 확립**: 프로토콜 바깥에서 명령 인가를 실제로 강제하며, 단일 정책 원천에서 엣지 런타임, 브로커 설정, CI 게이트로 일관된 규칙과 산출물을 생성합니다. 브로커의 네트워크 도달성 통제와 엣지의 파라미터 범위 검증이 상호보완적으로 결합되어 오작동과 비인가 제어를 방지합니다.
- **라이브 데모 실증**: 라이브 데모에서 올바른 토픽과 올바른 명령 이름으로 값 범위 위반(`Rpm=99999`)을 전송하면 어떤 브로커 토픽 ACL도 이를 차단할 수 없으며, 엣지 계층에서 거부됨을 실증합니다.
- **거버넌스 구조의 동형성**: 데이터 계약 게이트(ADR-0007)와 같은 정책 코드화(Policy-as-Code) 및 폐쇄형 실패 CLI 형태를 따르므로 데이터 계약 거버넌스와 명령 거버넌스가 동형(isomorphic)을 이룹니다. 또한 명령 권한 매트릭스는 ADR-0006이 보장하는 안정적인 노드 식별자 유일성 위에 놓입니다.
- **구현 제약 사항 (PoC 한계)**:
  - 브로커 ACL은 산출물 생성과 정적 검증만 담당합니다(실시간 RBAC는 연동하지 않았으며, 실제 집행은 브로커의 책임입니다).
  - 발행자 신원 확인은 브로커 및 MQTT 인증 계층의 책임입니다. 엣지는 주체 신원(`principal`)과 무관하게 동작하며 재인증이나 암호화 명령 서명(프로덕션 강화 과제)을 하지 않습니다. `command-policy.json`의 `principal` 필드는 브로커 ACL 항목 생성에만 쓰이며, 엣지 인가 엔진은 `principal`을 대조하지 않습니다.
  - 명령 감사 로그는 구조화된 콘솔 로그로만 출력됩니다(영속 분산 원장은 Bifrost 계층으로 발전했습니다).
  - 정책은 PoC 규모의 단일 파일로 관리합니다.
  - 이산 허용 값 집합(`oneOf`)은 v1 범위 밖이며, 숫자형 최소/최대 범위(min/max)만 지원합니다.

## 6. 관련 자산 및 링크

> 명령 인가 구현은 2026-07-08(`0b9b1ae`)에 [bifrost](https://github.com/yggdrasil-iiot/bifrost)로 이관되었습니다. 독립 모듈 [`legacy/pre-bifrost/`](../../legacy/pre-bifrost/)는 패키지 이름을 `yggdrasil.sparkplug.legacy`로 변경한 추출 전 데모 코드의 사본입니다.

- 소스 코드: bifrost [`core/acl/`](https://github.com/yggdrasil-iiot/bifrost/tree/main/core/src/main/java/yggdrasil/bifrost/core/acl) · 레거시 사본 [../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/acl/](../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/acl/)
- 엣지 강제 지점(셸): 레거시 사본 [`GuardedEdgeNode.java`](../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/GuardedEdgeNode.java) (현재 엣지 인가는 bifrost [`heimdall/`](https://github.com/yggdrasil-iiot/bifrost/tree/main/heimdall)에 있습니다)
- CI 게이트: bifrost [`gates/PolicyGate.java`](https://github.com/yggdrasil-iiot/bifrost/blob/main/gates/src/main/java/yggdrasil/bifrost/gates/PolicyGate.java)(구 `CommandPolicyGate`) · 레거시 사본 [`CommandPolicyGate.java`](../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/acl/CommandPolicyGate.java)
- 데모 애플리케이션: [../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/CommandAclDemo.java](../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/CommandAclDemo.java) — 실행 방법은 [README › 이관된 데모 실행](../../README.md#running)
- 정책 파일: [`legacy/pre-bifrost/registry/command-policy.json`](../../legacy/pre-bifrost/registry/command-policy.json), Rego 정책: `legacy/pre-bifrost/src/main/resources/opa/command_authz.rego`
- 연계 문서: ADR-0006 (식별자 유일성), ADR-0007 (스키마 게이트), `namespace-standard.md` §7
