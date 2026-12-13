# ADR-0002 — 접속 시점 상태 복원(State-on-Connect): Sparkplug-Aware 브로커 기반 상태 증명

- 상태: **Accepted** (다중 소비자 UNS 아키텍처 전제)
- 일자: 2026-06-03
- 근거: 실증 테스트 (`src/.../LateJoinerExperiment.java`), HiveMQ CE 2026.5

## 1. 배경 및 맥락 (Context)
Sparkplug B 표준 사양에서 클라이언트는 NBIRTH 메시지를 Retained 플래그 없이 전송합니다. 따라서 엣지 노드가 초기 기동 후 유휴(Idle) 상태를 유지하는 동안 새롭게 네트워크에 접속한 소비자(Late Joiner)는 토픽을 구독하더라도 즉시 현재 상태를 수신할 수 없습니다. 

UNS 환경에서는 다양한 엔터프라이즈 시스템(MES, 히스토리안, 모니터링 대시보드)이 동적으로 접속하므로, 접속 즉시 전체 설비의 최신 상태 및 메트릭 구조를 복원하는 메커니즘이 거버넌스 요구사항으로 대두됩니다.

## 2. 실험 및 검증 구성 (Experimental Setup)
동일한 검증 시나리오(`LateJoinerExperiment`)를 두 가지 브로커 구성 환경에서 비교 측정하였습니다. 엣지 노드가 NBIRTH 전송 후 유휴 상태일 때, 신규 소비자가 `spBv1.0/<group>/#` 및 `$sparkplug/certificates/#`를 구독하고 3초 이내에 상태를 수신하는지 여부를 검증하였습니다.

- **A 구성 (Non-Aware 브로커)**: HiveMQ CE 기본 구성 (Allow-All 확장 적용).
- **B 구성 (Sparkplug-Aware 브로커)**: A 구성 + `hivemq-sparkplug-aware-extension:4.33.4` (오픈소스 확장) 적용.
  - 실행: `docker compose -f docker-compose.yml -f docker-compose.aware.yml up -d --force-recreate`

## 3. 실측 결과 및 분석 (Findings & Evidence)
| 브로커 구성 | 접속 직후 상태 수신 여부 | 실측 판정 결과 |
|---|---|---|
| **A (Non-Aware)** | ❌ 미수신 (NO) | 토픽 수신 버퍼 공백. 명시적 Rebirth(NCMD) 명령을 발행한 후에야 `spBv1.0/.../NBIRTH` 수신 가능 |
| **B (Aware)** | ✅ 즉시 수신 (YES) | 접속 즉시 `$sparkplug/certificates/spBv1.0/Yggdrasil/NBIRTH/Edge1` (Retained, 136 Bytes) 수신 |

브로커 로그(B 구성): `Extension "Sparkplug Aware Extension" version 4.33.4 started successfully`. Aware 확장이 수신한 `NBIRTH`를 `$sparkplug/certificates/#` 네임스페이스에 Retained 상태로 미러링하는 동작을 확인했습니다. `DBIRTH`와 `NDEATH`의 동작은 아래 3.1절의 후속 실측에서 확인했습니다.

### 3.1 후속 실측: 인증서 수명주기 (2026-12-13)

`AwareCertLifecycleExperiment`(`src/main/java/yggdrasil/sparkplug/AwareCertLifecycleExperiment.java`)로 HiveMQ CE 2026.5와 `hivemq-sparkplug-aware-extension` 4.33.4(기본 설정) 환경에서 인증서 수명주기를 실측했습니다. Tahu 인코더로 만든 가상 edge 1대가 5개 단계를 순서대로 실행합니다. 각 단계가 끝난 뒤 clean-session으로 새로 접속한 구독자가 `$sparkplug/certificates/#`와 `spBv1.0/Yggdrasil/#`를 구독하고 `2.5 s` 동안 수신한 메시지를 기록했습니다. 모든 단계에서 수신한 인증서에는 retain 플래그가 설정되어 있었고, `spBv1.0/#`에서는 retained 메시지가 수신되지 않았습니다.

| 단계 | edge 동작 | 늦은 구독자가 받은 것 |
| --- | --- | --- |
| S1 | `NBIRTH`(`bdSeq` 0, definition `v1`) + `DBIRTH`(디바이스 `D1`, `Temp=20.5`) + `DDATA`(`Temp=21.0`) 발행 후 연결 유지, 추가 발행 없음 | `NBIRTH` 인증서 + `DBIRTH` 인증서(`Temp=20.5`, 이후 `21.0` 미반영) |
| S2 | `NDEATH`(`bdSeq` 0) 발행 후 연결 종료 | S1과 같은 두 인증서 유지, `NDEATH` 인증서 없음 |
| S3 | 새 세션(`bdSeq` 1)에서 `NBIRTH`(definition `v2`)만 발행, `DBIRTH` 미발행 | 새 `NBIRTH` 인증서 + 이전 세션의 `DBIRTH` 인증서(구 `DBIRTH` 타임스탬프가 새 `NBIRTH`보다 약 `8 s` 빠름) |
| S4 | `DISCONNECT` 없이 연결 끊김, 브로커가 Will `NDEATH`(`bdSeq` 1) 발행 | 두 인증서 모두 그대로 수신 |
| S5 | 재시작한 프로세스가 `bdSeq` 0을 재사용해 `NBIRTH`(definition `v3`) + `DBIRTH` 발행 | 두 인증서 모두 교체, `DBIRTH`와 `NBIRTH` 페이로드 타임스탬프 동일(같은 밀리초) |

1. `NDEATH`는 미러링되지 않고 인증서는 `NDEATH` 이후에도 남습니다. 태그 `4.33.4` 기준 `SparkplugPublishInboundInterceptor.java` 43-44행을 보면 Aware 확장은 `NBIRTH`와 `DBIRTH`만 시스템 토픽에 retained로 전달하고, `NDEATH`는 타임스탬프만 다시 씁니다. 인증서에는 메시지 만료 시간 `sparkplug.systopic.msgExpiry`(기본값 `4294967296 s`)가 붙습니다. 정상 `NDEATH`(S2)와 Will `NDEATH`(S4) 이후에도 인증서가 지워지지 않으므로, 인증서가 있다고 해서 edge가 온라인이라는 증거는 되지 않습니다.
2. 인증서에는 현재 값이 아니라 birth 시점의 원본 페이로드가 들어 있습니다. S1에서 `DDATA`(`Temp=21.0`)를 발행한 뒤에도 `DBIRTH` 인증서에는 `Temp=20.5`가 그대로 남아 있습니다.
3. 새 세션이 `DBIRTH`를 발행하지 않으면 이전 세션의 `DBIRTH` 인증서가 그대로 남습니다. S3에서 늦은 구독자는 새 `NBIRTH` 인증서와 이전 세션의 `DBIRTH` 인증서를 함께 받았습니다. 인증서로 상태를 복원하는 소비자는 페이로드 타임스탬프가 같은 edge의 `NBIRTH` 인증서 타임스탬프보다 엄밀히 앞선 `DBIRTH` 인증서를 이전 세션 메시지로 보고 버려야 합니다.
4. 재시작한 프로세스가 `bdSeq` 0을 재사용해 `NBIRTH`와 `DBIRTH`를 다시 발행하면 두 인증서가 모두 교체됩니다(S5). 이때 `DBIRTH`와 `NBIRTH`의 페이로드 타임스탬프는 같은 밀리초로 일치합니다. 따라서 `NBIRTH`와 타임스탬프가 같은 `DBIRTH` 인증서는 유효합니다.

실행 명령: Aware 브로커(`docker compose -f docker-compose.yml -f docker-compose.aware.yml up -d --force-recreate`)를 기동한 상태에서 `mvn -q exec:java -Dexec.mainClass=yggdrasil.sparkplug.AwareCertLifecycleExperiment`를 실행합니다(브로커 주소 변경: `-Dbroker=tcp://host:port`, 기본값 `tcp://localhost:1883`).

## 4. 아키텍처 결정 (Decision)
- **Sparkplug-Aware 브로커 확장 채택**: 다중 소비자 환경에서 접속 시점 상태 복원(State-on-Connect)은 브로커 측의 Sparkplug-Aware 확장을 통해 보장합니다.
- **상태 조회 전용 토픽 운용**: 초기 상태 복원이 필요한 소비자는 읽기 전용 토픽인 `$sparkplug/certificates/#`를 구독하여 상태 증명(Certificate)을 취득합니다.
- **Rebirth(NCMD) 기반 상태 복구 지양**: 개별 소비자가 기동할 때마다 엣지에 Rebirth를 요청하는 방식은 소비자 수 증가에 비례하여 Rebirth 폭풍(Storm) 및 네트워크 대역폭 급증을 초래하므로 지양합니다. Aware 브로커의 Retained 미러링은 소비자 수와 무관하게 O(1)의 전달 확장성을 제공합니다.

## 5. 결과 및 영향 (Consequences)
- **브로커 사양 거버넌스**: MQTT 브로커 선정 시 Sparkplug-Aware 확장 지원 여부가 필수 거버넌스 평가 항목으로 지정됩니다.
- **병행 읽기 전용 네임스페이스 수립**: `$sparkplug/certificates/#` 경로를 공식 네임스페이스 표준(`namespace-standard.md` §8)에 명시하고 관리합니다.
- **접근 통제(ACL) 반영**: 상태 증명 토픽에 대한 읽기 권한을 인가 정책에 포함하여 인가되지 않은 엔터티의 토폴로지 열람을 제한합니다.
- **한계와 후속 실측**: 2026-06-03 초기 실측에서는 `NBIRTH`만 검증했습니다. 2026-12-13 후속 실측(`AwareCertLifecycleExperiment`)에서 `DBIRTH`, 정상/Will `NDEATH`, `bdSeq` 재사용, 세션 간 인증서 일관성(새 `NBIRTH` 이후 이전 `DBIRTH` 잔존)을 추가로 확인했습니다. 다수 edge 환경, 짧은 `sparkplug.systopic.msgExpiry`의 실제 만료 동작, 실제 Muninn edge 환경의 동작은 아직 실측하지 않았습니다.

## 6. 관련 자산 및 링크
- 소스 코드: `src/main/java/yggdrasil/sparkplug/LateJoinerExperiment.java`, `src/main/java/yggdrasil/sparkplug/AwareCertLifecycleExperiment.java`
- 연계 ADR: ADR-0001 (Store-and-Forward 및 다중 소비자 아키텍처)
- 외부 참조: [HiveMQ Sparkplug Aware Extension](https://github.com/hivemq/hivemq-sparkplug-aware-extension)
