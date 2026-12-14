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

### 3.2 후속 실측: 다수 엣지 (2026-12-14)

`AwareMultiEdgeExperiment`(`src/main/java/yggdrasil/sparkplug/AwareMultiEdgeExperiment.java`)로 HiveMQ CE 2026.5와 `hivemq-sparkplug-aware-extension` 4.33.4(기본 설정) 환경에서 브로커 컨테이너를 재생성(`--force-recreate`, 데이터 볼륨과 이전 retained 메시지는 유지됨, §3.4 참고)한 뒤 다수 edge의 인증서 격리와 수집 동작을 실측했습니다. 모든 birth는 QoS 1로 발행하며, 각 단계가 끝난 뒤 clean-session으로 새로 접속한 구독자가 표에 적힌 필터를 구독하고 `2.5 s` 동안 수신한 메시지를 기록했습니다.

| 단계 | edge 동작 | 늦은 구독자가 받은 것 |
| --- | --- | --- |
| M1 | 각자 디바이스 `D1`을 가진 edge 3대(`Yggdrasil/E1`, `Yggdrasil/E2`, 다른 그룹의 동일 edge ID `Yggdrasil2/E1`)가 서로 다른 값으로 `NBIRTH` + `DBIRTH`(`D1`) 발행 | `$sparkplug/certificates/#` 구독 시 서로 다른 토픽 6개에서 인증서 6건 수신, 각 edge 고유 값 유지(`Temp` `20.5`, `30.5`, `40.5`) |
| M2 | `Yggdrasil/E1`이 정상 `NDEATH` 발행 후 연결 종료 | 같은 인증서 6건 |
| M3 | `Yggdrasil/E2`의 연결이 끊어져 브로커가 Will `NDEATH` 발행 | 같은 인증서 6건 |
| M4 | `Yggdrasil/E2`가 새 세션(`bdSeq=1`)에서 `DBIRTH` 없이 `NBIRTH`(정의 `y2-v2`)만 발행 | `Yggdrasil/E2`의 `NBIRTH` 인증서만 갱신, 기존 `Yggdrasil/E2` `DBIRTH`를 포함한 나머지 5건은 변경 없음 |
| M5 | 추가 edge 동작 없음(와일드카드 필터 검증) | `$sparkplug/certificates/spBv1.0/Yggdrasil/NBIRTH/+`에서 2건(`Yggdrasil` `NBIRTH` 2건), `$sparkplug/certificates/spBv1.0/+/DBIRTH/E1/+`에서 2건(두 그룹의 `E1` `DBIRTH` 각 1건) 수신 |
| M6 | `Scale` 그룹 edge 50대가 각각 `NBIRTH` 발행 뒤 정상 `NDEATH` 후 연결 종료 | `$sparkplug/certificates/spBv1.0/Scale/#`에서 서로 다른 토픽 50개, 인증서 50건 수신(마지막 메시지는 구독 후 `25 ms`). `-Dedges=500` 재실행에서는 500건 중 500건 수신(마지막 메시지는 구독 후 `154 ms`, 단일 로컬 Docker 브로커 기준이며 성능 주장은 아님) |

1. 인증서는 그룹, edge, 디바이스별 토픽에 따로 저장됩니다. 다른 그룹의 같은 edge ID나 다른 edge 아래의 같은 디바이스 ID가 서로 덮어쓰지 않습니다.
2. 한 edge의 `NDEATH`, Will 발행, rebirth는 다른 edge의 인증서를 바꾸지 않습니다.
3. M4에서 `DBIRTH` 없이 `NBIRTH`만 다시 발행했을 때 이전 `DBIRTH` 인증서가 그대로 남는 동작은 §3.1 결과 3과 같으며, edge 단위로만 일어납니다.

실행 명령: §3.1과 같이 Aware 브로커를 기동한 상태에서 `mvn -q exec:java -Dexec.mainClass=yggdrasil.sparkplug.AwareMultiEdgeExperiment`를 실행합니다(edge 수 변경: `-Dedges=<n>`, 기본값 `50`; 브로커 주소 변경: `-Dbroker=tcp://host:port`).

### 3.3 후속 실측: 짧은 인증서 만료 시간 (2026-12-14)

`AwareCertExpiryExperiment`(`src/main/java/yggdrasil/sparkplug/AwareCertExpiryExperiment.java`)로 확장의 `conf/config.properties`에서 `sparkplug.systopic.msgExpiry=10`(배포 기본값 `4294967296`)으로 줄였을 때 인증서 만료 동작을 실측했습니다. edge 1대(`Yggdrasil/ExpiryEdge`)가 전 구간 동안 `NDEATH` 없이 연결을 유지합니다. 각 늦은 구독자는 clean-session MQTT 3.1.1 클라이언트로 새로 접속해 이 edge의 인증서 토픽을 구독하고 `1 s` 동안 수신한 메시지를 기록했습니다.

| 단계 | edge 동작 | 늦은 구독자가 받은 것 |
| --- | --- | --- |
| X1 | `NBIRTH` + `DBIRTH`(`D1`) 발행 후 연결 유지(구독자를 `2 s` 간격으로 반복 접속) | birth 후 `2.3`, `4.3`, `6.3`, `8.3 s`에는 인증서 2건 모두 수신; `10.3`, `12.3`, `14.3`, `16.3 s`에는 edge가 연결된 상태였으나 0건 수신 |
| X2 | 약 `18 s` 시점에 rebirth 없이 `NDATA`와 `DDATA` 발행 | 0건 수신 |
| X3 | 같은 `bdSeq=0`으로 `NBIRTH` + `DBIRTH` 재발행 | `1.4 s` 뒤 접속한 구독자가 인증서 2건 모두 수신 |

1. 인증서 만료 시간은 edge의 마지막 메시지가 아니라 birth 시점부터 계산됩니다. 데이터 메시지(`NDATA`, `DDATA`)는 만료를 연장하지 않으며, 연결은 유지하지만 새 birth 없이 조용한 edge도 `msgExpiry`초가 지나면 인증서를 잃고 새 birth를 발행해야만 인증서가 다시 생깁니다.
2. 따라서 `msgExpiry`가 짧으면 마지막 birth 이후 `msgExpiry`초가 지난 edge의 상태를 늦은 구독자나 재기동된 JSON 브리지가 복원할 수 없습니다. 만료 시간은 예상되는 최대 birth 간격보다 길게 잡거나 기본값을 그대로 두어야 합니다.
3. 설정값 `10 s` 기준으로 인증서가 사라진 시점은 birth 후 `8.3 s`와 `10.3 s` 사이였으며, 정확한 만료 시각은 측정하지 않았습니다.

실행 명령: 확장의 `conf/config.properties` 사본에서 `sparkplug.systopic.msgExpiry=10`으로 설정해 Aware 브로커를 기동한 뒤 `mvn -q exec:java -Dexec.mainClass=yggdrasil.sparkplug.AwareCertExpiryExperiment`를 실행합니다(X1 확인 구간 변경: `-Dwindow=<s>`, 기본값 `16`).

### 3.4 후속 실측: 브로커 재시작 (2026-12-14)

`AwareCertRestartExperiment`(`src/main/java/yggdrasil/sparkplug/AwareCertRestartExperiment.java`)로 HiveMQ CE 2026.5와 `hivemq-sparkplug-aware-extension` 4.33.4(기본 설정) 환경에서 브로커 재시작 후 인증서 유지 여부를 실측했습니다. 중간에 브로커를 재시작할 수 있도록 두 모드로 나누어 작성했습니다. `seed <definition>`은 edge `Yggdrasil/RestartEdge`가 NBIRTH와 DBIRTH(D1)를 QoS 1로 발행한 뒤 NDEATH나 DISCONNECT 없이 연결을 끊고, `check <label>`은 새 clean-session 구독자로 그 edge의 인증서를 2.5초간 기록합니다. `hivemq/hivemq-ce` 이미지는 `/opt/hivemq/data`를 볼륨으로 선언하지만 실습용 compose 파일에는 이름 있는 볼륨 마운트가 없어 Docker가 컨테이너에 익명 볼륨을 붙입니다.

| 단계 | 브로커 조작 | 늦은 구독자가 받은 것 |
| --- | --- | --- |
| R0 | 재시작 없음 (`seed v1`) | 두 인증서 모두 수신 (정의 `v1`) |
| R1 | `docker restart`(SIGTERM 후 기동), 같은 컨테이너와 데이터 볼륨 | 두 인증서 모두 수신 (`v1`). 첫 실행에서는 2.5초 창이 끝날 때 집계 수가 1이었으나 두 인증서 모두 출력됨. 정의 `v5`로 재시작을 세 번 반복한 실행에서는 매번 2.5초 창 안에 둘 다 도착함 |
| R2 | 새 `seed v2` 후 `docker kill`(SIGKILL)과 `docker start`, 같은 컨테이너와 데이터 볼륨 | 두 인증서 모두 수신 (`v2`) |
| R3 | 새 `seed v3` 후 `docker compose up -d --force-recreate hivemq-ce` (새 컨테이너, 기존 익명 데이터 볼륨 승계) | 두 인증서 모두 수신 (`v3`) |
| R4 | 새 `seed v4` 후 `docker compose rm -sf hivemq-ce`와 `docker compose up -d hivemq-ce` (새 컨테이너와 새 익명 데이터 볼륨) | 인증서 없음 |

1. 인증서는 브로커 데이터 폴더(`/opt/hivemq/data`)에 retained 메시지로 저장되므로 일반 재시작, `SIGKILL` 후 기동, 데이터 볼륨을 유지하는 컨테이너 재생성(`--force-recreate`)을 거쳐도 남습니다. 컨테이너 삭제, `docker compose down`, 새 호스트 이전 등으로 데이터 볼륨이 바뀌면 사라집니다. 운영 브로커에서 인증서를 유지해야 한다면 영속 데이터 볼륨을 마운트해야 합니다.
2. 데이터 볼륨이 교체되어 인증서가 사라지면 각 edge가 새 birth를 발행하기 전까지 JSON 브리지는 인증서로 edge를 복구할 수 없으며, 복구 지연 경보(계약 §10.5)이 기한 초과(overdue)를 보고합니다.
3. 실제로는 브로커 재시작 뒤 다시 연결되는 edge가 어차피 새 NBIRTH를 발행합니다. 이 실측은 브로커가 자체적으로 무엇을 남겨 두는지 확인하려고 edge를 의도적으로 끊은 조건입니다.
4. `--force-recreate`가 데이터 볼륨을 그대로 넘기므로, `--force-recreate`로 시작한 §3.1~§3.3 실측은 빈 retained 저장소에서 출발하지 않았습니다. 다만 각 실측은 서로 다른 edge 이름과 토픽 필터를 썼고, 본문에 기록한 수치는 각 구독자가 실제로 받은 값입니다.

실행 명령: §3.1과 같이 Aware 브로커를 기동한 상태에서 `mvn -q exec:java -Dexec.mainClass=yggdrasil.sparkplug.AwareCertRestartExperiment -Dexec.args="seed v1"`을 실행하고, 위 방법 중 하나로 브로커를 재시작(`docker restart sparkplug-hivemq-ce` 등)한 뒤 `-Dexec.args="check R1"`으로 다시 실행합니다.

### 3.5 실제 Muninn edge: JSON 브리지 게이트 근거 (2026-12-14)

별도 실험 클래스는 추가하지 않았습니다. 근거는 JSON 브리지 게이트(`scripts/run-json-bridge-muninn-gate.sh`, 절차와 기록은 `docs/reproduce/json-bridge-muninn.md`)이며, Bifrost OPC UA 시뮬레이터 -> 실제 Muninn edge -> HiveMQ CE 2026.5(Sparkplug Aware Extension 4.33.4) -> `JsonBridgeMain` 구성을 `scripts/check-json-bridge-muninn.py`로 판정합니다. 이 게이트는 노드 경로와 `--device`를 지정한 디바이스 경로(`DBIRTH`/`DDATA`)에서 모두 동작합니다. 로컬(Windows Docker Desktop, 2026-12-13 및 2026-12-14)과 GitHub Actions(2026-12-13/14 실행 49172215812, 49174467212, 49187084349)에서 두 경로 모두 통과했으며, Muninn이나 Bifrost 변경을 병합하기 전에 수동으로 실행합니다.

1. **브리지 재시작 후 NBIRTH 인증서 복구(4단계)**: 게이트의 4단계는 Muninn이 계속 동작하며 새 birth를 발행하지 않는 상태에서 브리지를 종료하고 다시 시작합니다. 재시작한 브리지는 1단계와 같은 `generation`에서 A의 관측 digest와 함께 정의 A를 `VERIFIED`, online, ready 상태로 보고합니다. 브리지는 NBIRTH 타임스탬프에서 `generation`을 계산하고 `spBv1.0/...` 메시지는 retained가 아니므로, Muninn의 `governed_definition` 메트릭이 담긴 원래 NBIRTH는 `$sparkplug/certificates/...`의 NBIRTH 인증서에서만 올 수 있습니다.
2. **같은 generation의 DATA 복구와 DBIRTH 인증서(4단계)**: 4단계는 다음 DATA가 들어올 때 모든 값이 같은 `generation`에서 `LIVE`로 돌아오는지도 확인합니다. 브리지는 수락한 birth가 없으면 DATA를 거부하므로, 디바이스 경로에서 이 확인이 통과했다는 것은 브리지가 Muninn의 DBIRTH 인증서에서 디바이스 세션을 복구했다는 뜻입니다.
3. **Muninn 재시작과 `bdSeq` 0 재사용(6단계)**: 6단계에서 Muninn을 재시작하면 `bdSeq`가 다시 0이 되고 브리지가 새 `generation`을 엽니다. 이는 재시작한 프로세스가 `bdSeq` 0을 다시 쓸 때 인증서가 교체된다는 §3.1 결과 4와 어긋나지 않지만, 게이트가 인증서 교체 자체를 확인하지는 않습니다.

게이트가 다루지 않는 것: Muninn의 NDEATH나 Will 이후 인증서가 남는지 여부(5단계는 브리지 출력만 확인), 이전 DBIRTH 인증서가 남는 Muninn 재시작(디바이스 모드에서 Muninn은 매 NBIRTH마다 DBIRTH를 함께 발행), 계층 인코딩(B) 토픽, 브로커 하나에 여러 Muninn 프로세스를 붙이는 경우, Muninn과 짧은 `msgExpiry` 조합입니다.

## 4. 아키텍처 결정 (Decision)
- **Sparkplug-Aware 브로커 확장 채택**: 다중 소비자 환경에서 접속 시점 상태 복원(State-on-Connect)은 브로커 측의 Sparkplug-Aware 확장을 통해 보장합니다.
- **상태 조회 전용 토픽 운용**: 초기 상태 복원이 필요한 소비자는 읽기 전용 토픽인 `$sparkplug/certificates/#`를 구독하여 상태 증명(Certificate)을 취득합니다.
- **Rebirth(NCMD) 기반 상태 복구 지양**: 개별 소비자가 기동할 때마다 엣지에 Rebirth를 요청하는 방식은 소비자 수 증가에 비례하여 Rebirth 폭풍(Storm) 및 네트워크 대역폭 급증을 초래하므로 지양합니다. Aware 브로커의 Retained 미러링은 소비자 수와 무관하게 O(1)의 전달 확장성을 제공합니다.

## 5. 결과 및 영향 (Consequences)
- **브로커 사양 거버넌스**: MQTT 브로커 선정 시 Sparkplug-Aware 확장 지원 여부가 필수 거버넌스 평가 항목으로 지정됩니다.
- **병행 읽기 전용 네임스페이스 수립**: `$sparkplug/certificates/#` 경로를 공식 네임스페이스 표준(`namespace-standard.md` §8)에 명시하고 관리합니다.
- **접근 통제(ACL) 반영**: 상태 증명 토픽에 대한 읽기 권한을 인가 정책에 포함하여 인가되지 않은 엔터티의 토폴로지 열람을 제한합니다.
- **한계와 후속 실측**: 2026-06-03 실측은 `NBIRTH`만 다루었습니다. 2026-12-13 후속 실측(`AwareCertLifecycleExperiment`)에서 `DBIRTH`, 정상 및 Will `NDEATH`, `bdSeq` 재사용, 세션 간 인증서 일관성을 추가했고, 2026-12-14 후속 실측에서 최대 500대까지의 다수 edge(`AwareMultiEdgeExperiment`)와 짧은 `sparkplug.systopic.msgExpiry`(`AwareCertExpiryExperiment`)를 추가했습니다. 브로커 재시작은 §3.4(`AwareCertRestartExperiment`)에서 실측했고, 실제 Muninn edge의 인증서 복구는 §3.5에 나열한 경우에 한해 JSON 브리지 게이트가 다루며, 클러스터 환경과 부하가 걸린 대규모 edge 환경은 아직 실측하지 않았습니다.

## 6. 관련 자산 및 링크
- 소스 코드: `src/main/java/yggdrasil/sparkplug/LateJoinerExperiment.java`, `src/main/java/yggdrasil/sparkplug/AwareCertLifecycleExperiment.java`, `src/main/java/yggdrasil/sparkplug/AwareMultiEdgeExperiment.java`, `src/main/java/yggdrasil/sparkplug/AwareCertExpiryExperiment.java`, `src/main/java/yggdrasil/sparkplug/AwareCertRestartExperiment.java`
- 연계 ADR: ADR-0001 (Store-and-Forward 및 다중 소비자 아키텍처)
- 외부 참조: [HiveMQ Sparkplug Aware Extension](https://github.com/hivemq/hivemq-sparkplug-aware-extension)
