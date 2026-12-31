# UNS JSON 브리지 출력 계약 (초안 v1)

> 상태: 초안 v1 (2026-12-13)
>
> ADR-0004의 governed Sparkplug→JSON 브리지가 발행할 출력 규격이다. 이 계약의 1차~10차 범위는 `JsonBridgeCore`에 구현되어 있다. 구현된 항목과 아직 구현하지 않은 항목은 §10을 참고한다. 영문 번역본은 [`uns-json-bridge-contract.en.md`](uns-json-bridge-contract.en.md)이다.

## 1. 범위

- JSON 네임스페이스의 소비자 중립 계약이다. 특정 플랫폼의 속성 모델 같은 소비자별 매핑은 범위 밖이다.
- 브리지는 Primary Host가 아니다(ADR-0001). 완전한 이력은 기록 계층의 몫이다. 브리지는 누락을 메울 의무가 없으며 누락을 드러낼 뿐이다.
- 명령 경로(NCMD, DCMD)는 범위 밖이다. 브리지는 NCMD나 STATE를 발행하지 않는다.
- 1차 구현 범위는 영속 세션 모드(`--session`)의 Muninn 엣지이다. Muninn 저장소: [yggdrasil-iiot/muninn](https://github.com/yggdrasil-iiot/muninn).

## 2. 입력 전제 (Muninn `--session`)

Muninn README와 소스를 기준으로 정리한 전제이다.

| 항목 | 사실 |
| --- | --- |
| NBIRTH | `governed_definition`(Bytes), `bdSeq`(Int64), `Node Control/Rebirth`(false) 세 메트릭만 들어 있다. 값 메트릭은 없다. |
| 첫 값 위치 | 디바이스가 있으면 DBIRTH에, 없으면 NDATA에 담긴다. `--hierarchy`가 없으면 NDATA 메트릭 이름은 어떤 birth에도 선언되지 않는다. |
| 별칭 | Muninn은 별칭을 쓰지 않는다. |
| `seq` | NBIRTH에서 0으로 시작해 메시지마다 1씩 증가하고 255 다음에는 0이 된다. NDEATH에는 없다. |
| `bdSeq` | NBIRTH와 NDEATH에만 담기고 DATA에는 없다. `--session`에서는 마지막 값을 디스크의 `--session-store` 디렉터리에 저장하므로 프로세스가 재시작해도 0이 아니라 다음 값부터 이어가며, CONNECT마다 1씩 증가해 255 다음은 0이 된다. |
| QoS | NBIRTH, DBIRTH, NDATA, DDATA는 QoS 0이고 NDEATH만 QoS 1이다. |
| 정의 검증 | Muninn은 정의 바이트의 SHA-256을 같은 디렉터리의 `manifest.json`과 비교한다. 이는 출처 무결성 확인이며 발행자 인증이 아니다. 정의의 `ref`와 `version`은 NBIRTH에 없으며 브리지는 설정에서만 읽는다. |
| 샘플 메타데이터 | 각 샘플 메트릭에는 항상 `Quality`(Int32: 192/0/500)와 `ua_statuscode`(UInt32) 속성이 붙는다. `ua_server_timestamp`와 메트릭 `timestamp`(소스 시각)는 값이 없으면 생략하며 전송 시각으로 채우지 않는다. |
| Rebirth | NCMD Rebirth를 받으면 Muninn은 정의를 다시 검증하고 재발행한다. 검증에 실패하면 NDEATH를 보내고 종료한다. Muninn은 스스로 rebirth하지 않는다. |
| 발행 방식 | Muninn은 예외 보고 방식이 아니라 주기마다 모든 멤버를 발행한다. |

## 3. 입력 프로필

- 입력 프로필은 입력에서 추론하지 않고 브리지 설정에서 엣지별로 고정한다. 추론하면 발행자가 `governed_definition`을 빼서 프로필을 낮출 수 있다.
- `governed`: 등록된 Muninn 엣지용이다. 정상 값을 발행하려면 허용 digest 집합(§6)이 설정되어 있어야 하며, 집합이 비어 있으면 결과는 `UNCONFIGURED`가 되고 해당 엣지는 차단된다. `Quality`나 `ua_statuscode`가 없거나 형식이 잘못된 샘플은 거부된다. 예외: 두 속성이 모두 없는 결측값은 결측으로 발행된다.
- `generic`: 그 밖의 발행자용이다. 빠진 필드는 생략한다. 어떤 프로필에서도 브리지는 `Quality` 192를 임의로 생성하지 않는다.
- NBIRTH의 `governed_definition`을 설정된 digest와 비교한다. `VERIFIED`이면 `members`는 이를 선언하는 birth 없이도 DATA가 실을 수 있는 이름과 타입도 제공한다.
- 발행자와 토픽의 결합은 브로커 ACL의 몫이다. ACL을 강제하기 전에는 프로필 설정만으로 발행자 인증이 되지 않는다.
- 설정한 프로필은 `_status.profile`에 노출한다.

## 4. 토픽과 값 메시지

- 토픽은 `uns/v1/{group}/{edge}/{device}/{metricPath}`이다.
- 디바이스 계층은 항상 둔다. 1차 범위 이전 규칙 `uns/{group}/{edge}/{metricPath}`에서는 두 디바이스의 같은 메트릭이 서로 덮어쓴다. 노드 수준 메트릭은 디바이스 자리에 `_node`를 쓴다. `_`로 시작하는 디바이스 ID(`_node`, `_status` 등)는 예약되어 있다.
- 경로에 `v1`을 넣는 이유는 페이로드 버전만으로 토픽 구조 변경을 알릴 수 없고, 구조를 바꾸면 기존 `uns/` 구독이 깨지기 때문이다.
- 식별자 안의 `:`은 그대로 유지한다(네임스페이스 표준 §2).
- 값 메시지는 토픽당 retained 메시지 1건이며 QoS 1로 발행한다.

```json
{"v":1,"value":42.5,"datatype":"Double","sourceTime":1765600000123,"serverTime":1765600000125,"quality":192,"uaStatusCode":0,"state":"LIVE","generation":"E1@1765600000000","seq":17,"definitionSha256":"9f2c…"}
```

| 필드 | 필수 | 규칙 |
| --- | --- | --- |
| `v` | 예 | JSON 계약 메이저 버전이다. 필드 추가는 하위 호환되며 소비자는 모르는 필드를 무시한다. UDT SemVer와 별개이다. |
| `value` | 예 | 아래 값 표현 규칙을 따른다. |
| `missing_reason` | 아니오 | Q-wire v1 `missing_reason` 속성의 원문 문자열로, `"value": null`일 때만 나타나고 입력에 없으면 생략되며 camelCase 대신 계약의 철자를 따른다. |
| `datatype` | 예 | Sparkplug `MetricDataType` 이름이다. |
| `sourceTime` | 아니오 | 메트릭 `timestamp`이다. 값이 없으면 생략하며 전송 시각이나 브리지 수신 시각으로 채우지 않는다. |
| `serverTime` | 아니오 | 속성 `ua_server_timestamp`이다. 값이 없으면 생략한다. |
| `quality` | `governed` 예 / `generic` 아니오 | 원본 `Quality`이다. 브리지가 변경하지 않는다. 상태가 없는 결측값에는 없다. |
| `uaStatusCode` | `governed` 예 / `generic` 아니오 | 원본 `ua_statuscode` (UInt32)이다. 상태가 없는 결측값에는 없다. |
| `state` | 예 | `LIVE` 또는 `STALE`이다. 브리지가 관측한 세션 상태이며 소스의 `quality`와 별개이다. |
| `staleReason` | `STALE`일 때 | `NDEATH`, `DDEATH`, `SEQ_GAP`, `DIGEST_MISMATCH`, `MISSING_METADATA`, `BRIDGE_RESTART`, `NOT_IN_BIRTH` 중 하나이다. `BRIDGE_RESTART`는 이전 세대의 값과 세션이 확실하지 않은 값도 표시한다(§10.10). |
| `generation` | 예 | 브리지가 수락한 NBIRTH에 부여하는 식별자이다. 엣지와 NBIRTH 페이로드 타임스탬프를 합쳐 만든다. NBIRTH에 페이로드 시각이 없으면 브리지는 대신 자체 번호를 사용한다(`{edge}@untimed-{n}`). `bdSeq`는 0부터 다시 시작하므로 세션 구분에 쓸 수 없다. 소비자는 이 값으로 값 메시지와 `_status`를 대조한다. 입력 구별 자체를 보장하지는 않는다(§5 한계). |
| `seq` | 아니오 | 값을 실은 DATA 메시지 또는 실시간 birth의 `seq`이다. `STALE` 재발행에는 없다. |
| `definitionSha256` | `governed` 예 | 이 값이 속한 세대의 NBIRTH `governed_definition` 바이트 SHA-256(16진수)이다. |

값 표현 규칙:
- 2^53을 넘는 Int64/UInt64는 문자열로 발행하며 `datatype`으로 타입을 구분한다.
- NaN과 ±Infinity는 문자열 `"NaN"`, `"Infinity"`, `"-Infinity"`로 발행한다.
- 문자열에는 완전한 JSON 이스케이프를 적용한다.
- Sparkplug `is_null`은 `"value": null`로 발행한다.
- Q-wire v1은 결측을 직접 표시하는 Muninn의 계약이며, 브리지는 바이트 사본을 `docs/contracts/upstream/q-wire.md`에 두고 `pins.json`에 고정한다. 결측 판독값에는 String 속성 `missing_reason`이 붙는다. 브리지는 이런 메트릭을 `"value": null`로 발행하고 `value` 바로 뒤에 `missing_reason`을 기록하며, 사유가 계약 표에 없어도 원문 문자열을 그대로 유지한다. 이런 메트릭에는 일반 값을 절대 기록하지 않는다. 값이 함께 있는 메트릭에 이 속성이 들어오면(W2는 `is_null`일 때만 허용한다), 브리지는 값을 버리고 결측으로 발행하며 이는 브리지 자체 선택에 따른 fail closed 동작이다. 이 속성이 없는 `is_null` 메트릭은 이전과 마찬가지로 `missing_reason` 없이 발행한다. 필드 이름은 다른 필드의 camelCase가 아니라 계약의 철자를 따른다.
- Bytes 메트릭 값은 v1에서 발행하지 않는다.
- `is_historical` 값은 retained 현재 값을 덮어쓰지 않아야 하며 v1에서는 발행하지 않는다.
- Muninn 초안 계약 Q-wire event v2(브리지 보관 바이트 사본 `docs/contracts/upstream/q-wire-event-v2.md`)에서 정의하는 체결 결과는 현재 값이 아니라 이벤트다. DBIRTH(실시간 또는 인증서)나 DATA에 `record_kind` 속성이 있는 디바이스라면 브리지는 값 토픽이든 격리 토픽이든 아무것도 발행하지 않는다. 이 상태는 해당 디바이스의 `record_kind` 없는 다음 DBIRTH나 새 NBIRTH가 올 때까지 이어진다. 이런 디바이스에서 DATA나 실시간 DBIRTH가 오면 브리지는 앞서 발행한 그 디바이스 값을 STALE(`NOT_IN_BIRTH`)로 다시 발행하고 `vanishMillis` 뒤에 지운다(§10.4). 그 디바이스의 메시지는 `seq` 검사에는 그대로 포함되지만, 브리지는 형식이 올바른지 판단하지 않으며 건수로 세지도 않는다. 아직 이런 디바이스로 확인되지 않은 디바이스의 DDATA는 `record_kind`가 있더라도 먼저 W22를 검사하며(§10.9), 이를 어긴 메시지로는 상태가 바뀌지 않는다.
- `_types_/`, `Node Control/`, `bdSeq`, `governed_definition` 메트릭은 값 토픽으로 발행하지 않는다.

## 5. 세션 규칙

11차 범위에서 이 절의 규칙 일부가 바뀌었으며, 서로 다른 부분은 §10.10을 적용한다.

상태 토픽은 `uns/v1/{group}/{edge}/_status/state`이며 retained, QoS 1로 발행한다.

```json
{"v":1,"profile":"governed","online":true,"ready":true,"generation":"E1@1765600000000","bdSeq":0,"definition":{"observedSha256":"9f2c…","allowed":["9f2c…","41ab…"],"result":"VERIFIED","ref":"line1-mixer","version":"2.27.0"},"counters":{"seqGaps":0,"rejectedSamples":0,"notInBirth":0,"dataWithoutBirth":0,"malformedMessages":0}}
```

`online`은 Sparkplug 연결 상태이고 `ready`는 데이터를 신뢰할 수 있는지 나타낸다. `ref`와 `version`은 설정에서 가져온다. 엣지가 인증서 NBIRTH를 기다리는 동안에는 `_status`에 `recovery` 객체(`since`: 브리지 시계 기준 대기 시작 시각의 에포크 밀리초, `overdue`: 기한 초과 여부)가 실린다. `recovery`가 없는 `_status`는 복구 경보 대기가 진행 중이 아님을 의미한다. 오프라인 엣지에는 브리지가 해당 엣지의 인증서를 수락할 수 있는 동안에도 `recovery`가 없다.

브리지 상태 토픽은 `uns/v1/_bridge/{bridgeId}`(retained)이며 MQTT Will로 `{"v":1,"online":false}`를 설정한다. 브리지가 비정상 종료해도 retained `LIVE` 값이 남으므로 이 값이 `false`인 동안 소비자는 그 브리지가 발행한 모든 `state`를 신뢰하지 않는다.

| 사건 | 브리지 동작 |
| --- | --- |
| NBIRTH | 새 `generation`을 연다. 해당 엣지의 이름 및 별칭 캐시를 비운다(별칭 키: 그룹, 엣지, 디바이스 또는 `_node`, 별칭). 다음 기대 `seq`를 NBIRTH의 `seq` + 1로 설정한다. digest를 계산해 판정한다(§6). `_status`를 갱신한다. 이전 세대의 LIVE 값은 `STALE` (`BRIDGE_RESTART`)이 된다. Muninn의 NBIRTH에는 값이 없고, `generic` 발행자의 NBIRTH에 담긴 값은 발행한다. 이미 알려졌거나 종료된 세션의 NBIRTH가 늦게 도착하면 새 세대를 열지 않는다. |
| DBIRTH | 해당 디바이스의 이름과 타입을 캐시에 등록하고, 값이 현재 세션에 속함이 확인되면 `LIVE`로 발행한다(§10.10). |
| 기대 `seq`의 DATA | 이름, 타입, 메타데이터를 검증한 뒤, 메시지가 현재 세션에 속함이 확인되고 같은 디바이스의 이후 메시지가 대기 중이 아니면 `LIVE`로 발행한다(§10.10). |
| 어떤 birth에도 없는 이름의 DATA | `governed`에서는 허용 digest 집합의 정의 멤버와 비교해 없으면 거부하고 `notInBirth`를 올린다. `generic`에서는 발행한다. |
| `governed` 샘플의 `Quality`/`ua_statuscode` 누락 또는 형식 오류 | 브리지는 샘플을 거부하고 `rejectedSamples` 카운터를 올리며, 토픽의 마지막 값이 `LIVE`였다면 이전 값을 `STALE` (`MISSING_METADATA`)로 재발행한다. 예외로 `Quality`와 `ua_statuscode`가 둘 다 없는 Q-wire v1 결측 판독값은 거부하지 않고(W3에 따라 상태를 받았을 때만 포함한다) 결측(`"value": null`과 `missing_reason`)으로 발행해 이전 값을 더는 쓰지 않지만(W5), 형식이 잘못된 `Quality`나 `ua_statuscode`가 붙은 결측 판독값은 그대로 거부한다. |
| Q-wire v2의 W22를 어긴 DDATA | 브리지는 메시지의 값을 하나도 발행하지 않고 `malformedMessages` 카운터를 올린다. 이미 발행된 값은 그대로 두고 `seq`는 반영한다(§10.9). |
| 짧은 재정렬 창 안의 `seq` 중복 또는 순서 바뀜 | `seq`가 같은 메시지는 세션과 내용을 비교해 중복을 버리고, 창 안에서 재정렬하며, 255→0 순환을 처리한다. |
| 창 이후에도 남는 `seq` 앞쪽 누락 | 영향을 받는 값을 `STALE` (`SEQ_GAP`)로 표시하고 `seqGaps`를 증가시킨다. 알려진 같은 세대 안에서는 이름, 타입, 메타데이터 검사를 통과한 이후 샘플이 오면 메트릭이 `LIVE`로 돌아온다. 인증서가 있는 경우 별칭만 담긴 DDATA를 보내는 디바이스는 이름이 확인될 때까지 대기한다(§10.10). Muninn은 주기마다 모든 멤버를 보내므로 다음 주기들에 복구된다. |
| `seq` 0 또는 초기화 의심(birth 유실 가능) | 세대가 불확실하다. 엣지를 `STALE`로 표시하고 `$sparkplug/certificates/#`를 재구독해 retained NBIRTH/DBIRTH를 받는다. 허용 digest 집합 안이면 새 세대를 열고, 밖이면 §6 규칙을 따른다. 정해진 시간 안에 복구되지 않으면 경보 수준을 높인다. |
| 현재 세대 `bdSeq`와 같은 NDEATH | `_status.online=false`, `ready=false`로 바꾼다. 이 엣지의 값은 삭제하지 않고 마지막 값 그대로 `STALE`(`NDEATH`)로 재발행한다(Kafka egress의 STALE tombstone과 같은 방식, 네임스페이스 표준 §2.2). 다음 NBIRTH까지 DATA를 거부한다. 거부된 DATA는 `dataWithoutBirth`(§10.7)에 계수된다. |
| 다른 `bdSeq`의 NDEATH | `bdSeq`가 다른 NDEATH는 이전 세대의 지연된 Will로 보고 무시한다. 단, 엣지가 인증서를 기다리는 동안에는 §10.2에 따라 보류한다. 재시작된 프로세스가 우연히 `bdSeq` 0을 다시 쓸 수 있다(한계). |
| DDEATH | 그 디바이스만 `STALE`(`DDEATH`)로 표시하고 새 DBIRTH까지 DDATA를 거부한다. 거부된 DATA는 `dataWithoutBirth`(§10.7)에 계수된다. Muninn은 DDEATH를 보내지 않으며 `generic` 발행자용 규칙이다. |
| 새 birth에서 빠진 메트릭 또는 디바이스 | 토픽을 `STALE`로 표시한 뒤 정해진 시간이 지나면 빈 retained 메시지로 지운다. |
| 브리지 재시작 | 1) 먼저 브리지가 발행한 `uns/v1/{group}/#`를 구독해 retained 토픽 목록을 파악한다. 2) 그 토픽들을 `STALE`(`BRIDGE_RESTART`)로 재발행한다. 3) `$sparkplug/certificates/#`에서 NBIRTH/DBIRTH를 받는다. 4) `seq` 기준은 인증서의 0이 아니라 첫 실시간 DATA에서 잡는다. |
| 브로커 연결 끊김 | 입력 연결이 끊어지는 즉시 모든 LIVE 값은 `STALE`(`BRIDGE_RESTART`)로 전환되고 `online`은 미확정 상태가 된다. 재연결 후에는 브리지 재시작과 동일하게 처리한다. |

Aware 인증서 활용(2026-12-13 실측, ADR-0002 §3.1):
- 인증서는 원본 birth 페이로드이며 NDEATH 이후에도 남는다. 인증서 birth에서는 세대 정보만 얻는다. 새 DATA가 올 때까지 값은 `STALE`로 유지하고, 실시간 메시지가 올 때까지 `online`은 미확정 상태로 둔다.
- 새 NBIRTH는 이전 세션의 DBIRTH 인증서를 지우지 않는다. 같은 엣지의 NBIRTH 인증서보다 페이로드 시각이 이른 DBIRTH 인증서는 버린다. 예외: 최대 5 ms 이르고 `seq`가 1~5인 인증서는 새 세션의 것일 수 있으므로 브리지가 다시 요청한다. 시각이 같으면 유효하다(실측: 같은 밀리초). 두 시각 모두 엣지의 시계에서 나오므로 시계 동기화는 필요 없다. 엣지는 페이로드 시각을 채워야 하며, Muninn은 이를 채운다.
- 인증서에는 메시지 만료 시간 `sparkplug.systopic.msgExpiry`(기본 4294967296초)가 설정된다. 만료 시간은 birth 시점부터 계산되며 데이터 메시지로 연장되지 않아 연결된 엣지의 인증서도 그 시간이 지나면 사라진다(ADR-0002 §3.3 실측). 운영자가 이 값을 줄여 인증서가 사라지면 브리지는 다음 실시간 birth가 올 때까지 엣지를 `STALE`로 유지한다.

브리지는 NCMD나 STATE를 발행하지 않는다. Primary Host가 아니며, rebirth 재검증이 실패하면 Muninn이 피드를 종료하므로 비-Primary 브리지가 피드를 중단시킬 위험을 막아야 한다.

한계:
- birth가 유실되고 `seq`가 우연히 기댓값과 일치하면 브리지는 시각과 인증서도 비교한다(§10.10). 이마저도 다르지 않으면 세대 변경을 감지할 수 없다.
- 입력 QoS가 0이므로 출력 QoS 1은 종단 간 보장이 아니다.
- 발행 측이 `.timestamp(null)`을 지정하지 않으면 Tahu의 `MetricBuilder`에서 빌드 시각이 메트릭 타임스탬프로 채워지며, 전송된 메시지에 타임스탬프가 없을 때만 디코더 반환값이 `null`이 된다. Muninn에서는 OPC UA 소스 시각이 없을 때 `.timestamp(null)`을 지정한다. 기본값을 그대로 두면 빌드 시각이 `sourceTime`으로 전송되며, 브리지에서는 차이를 구분할 수 없다.

## 6. 정의 digest 판정

- 브리지는 항상 NBIRTH의 `governed_definition` 바이트에서 SHA-256을 계산한다.
- `governed` 프로필에서는 설정으로 엣지별 허용 digest 집합을 지정한다. 집합에는 현재 정의를 넣으며 롤아웃 기간에만 다음 정의를 함께 넣는다. 이 집합은 Muninn이 검증하는 같은 원본(`recipe/<ref>/<version>/`와 `manifest.json`)에서 생성한다. 마운트된 레지스트리와 대조하는 재검증은 선택 사항이다.
- 판정 결과는 네 가지이다.
  - `VERIFIED`: 허용 집합에 들어 있다.
  - `MISMATCH`: 허용 집합 밖에 있다.
  - `MISSING`: NBIRTH에 정의가 없다.
  - `UNCONFIGURED`: 허용 집합이 설정되지 않았다(`governed`에서는 설정 오류이며 차단한다).
- `governed`에서 `VERIFIED`가 아니면 그 세대의 새 값을 차단한다. 직전에 수락된 세대의 값은 원래 `definitionSha256`을 유지한 채 `STALE`(`DIGEST_MISMATCH`)로 재발행한다. 관측된 digest, 허용 집합, 판정 결과를 `_status.definition`에 기록한다. 선택 사항으로 차단된 값을 non-retained 격리 토픽 `uns/v1/_quarantine/{group}/{edge}/…`로 보낼 수 있다(ADR-0009 DLQ와 마찬가지로 삭제가 아닌 격리이다).
- `generic`에서는 차단하지 않고 판정 결과만 기록한다.
- 원본 `spBv1.0` 메시지와 기록 계층은 건드리지 않는다. 파생 사본을 차단하는 일은 "OT 데이터는 버리지 않는다"(ADR-0012) 원칙과 충돌하지 않는다. DriftMonitor(ADR-0012)는 관측 용도이며, 이 판정으로 브리지 출력 적합 여부를 가린다.
- digest 일치는 출처 무결성 확인이며 발행자 인증이 아니다.

## 7. 전달

- 값 메시지, `_status`, 브리지 상태는 모두 retained, QoS 1로 발행한다. retained 메시지가 유실되면 잘못된 마지막 값이 그대로 남는다.
- 상태가 바뀔 때는 `_status`를 먼저 발행하고 값 메시지를 뒤에 발행한다. 둘은 한 묶음으로 전달되지 않으므로 소비자는 값의 `generation`과 `_status.generation`을 비교한다.
- 브리지는 이력을 보장하지 않는다. 이 출력으로 쌓은 이력은 정본이 아니다.

## 8. 검증 시나리오

아래 목록은 게이트 후보이다. 1차 범위에서 확인한 시나리오는 §10에 적었다. 구성은 Muninn 또는 합성 Tahu 발행자 → Sparkplug Aware Extension을 적용한 HiveMQ CE → 브리지 → JSON 관측기이다. 한 엣지에 Muninn 인스턴스 둘을 띄우면 클라이언트 ID가 충돌하므로 디바이스 충돌, `seq` 주입, `generic` 입력 검증에는 합성 발행자가 필요하다.

| # | 시나리오 | 입력 | 기대 |
| --- | --- | --- | --- |
| 1 | 같은 메트릭 이름을 쓰는 두 디바이스 | 합성 | 서로 다른 토픽으로 발행 |
| 2 | Uncertain(192 + Uncertain 코드) | Muninn + 모의 상태 | `quality` 192, 원본 `uaStatusCode` |
| 3 | `Uncertain_LastUsableValue` | 위와 같음 | `quality` 500 |
| 4 | 소스 타임스탬프 없음 | 합성 | `sourceTime` 생략, 브리지 시각으로 채우지 않음 |
| 5 | NDEATH | Muninn | 모든 값 `STALE`(`NDEATH`), `online=false` |
| 6 | NDEATH 이후 다음 NBIRTH 전의 DATA | 합성 | 거부 |
| 7 | `seq` 앞쪽 누락 | 합성 | `STALE`(`SEQ_GAP`), 다음 주기에 메트릭별 `LIVE` 복귀 |
| 8 | `seq` 중복, 순서 바뀜, 255→0 | 합성 | 중복 폐기, 순환 처리 |
| 9 | `seq` 0 재등장(birth 유실) | 합성 | 엣지 `STALE`, 인증서에서 복구 |
| 10 | 브리지 재시작 | Muninn | 기존 retained `STALE`(`BRIDGE_RESTART`), 인증서에서 DBIRTH 복구, 첫 DATA에서 `seq` 기준 설정 |
| 11 | 새 세션이 DBIRTH 없이 NBIRTH만 보낸 뒤 브리지 재시작 | 합성 | 타임스탬프로 이전 DBIRTH 인증서 폐기 |
| 12 | NDEATH 이후 브리지 재시작 | 합성 | 인증서는 있으나 `online` 미확정, 값 `STALE` |
| 13 | 브리지 강제 종료 | Muninn | `_bridge` Will `online:false` |
| 14 | 재시작으로 `bdSeq` 0 반복 | 0을 반복하는 합성 엣지 (`JsonBridgeRecoveryTest`) | 새 `generation`으로 구분 |
| 15 | 허용 집합 밖의 digest | 정상 Muninn, 브리지 집합만 변경 | 새 값 차단, 이전 값 `STALE`(`DIGEST_MISMATCH`) |
| 16 | 롤아웃(집합에 현재 + 다음 포함) | Muninn 정의 변경 + rebirth | 공백 없이 새 세대 `VERIFIED` |
| 17 | `Quality` 없는 `governed` 샘플 | 합성 | 거부, `MISSING_METADATA` |
| 18 | `generic` 발행자 | 합성 | 누락 필드 생략, 192 임의 생성 없음 |
| 19 | 새 birth에서 빠진 메트릭 | 합성 | `STALE` 표시 후 삭제 |
| 20 | DDEATH | 합성 | 그 디바이스만 `STALE` |
| 21 | Int64 경계값, NaN, 특수 문자열 | 합성 | §4 규칙과 일치 |

시나리오 10~12의 브로커 인증서 동작은 이미 실측했다(ADR-0002 §3.1). 여기서는 브리지 동작을 검증한다.

## 9. 남은 결정

결정됨 (2026-12-14):
- **Kafka egress 노드 수준 키**: 노드 수준 메트릭의 키를 `{cell}/{metricPath}`에서 예약 식별자 `_node/{metricPath}`로 바꾸고, 디바이스 메트릭은 `{device_id}/{metricPath}`를 유지한다. 네임스페이스 표준 §3은 셀 이름과 같은 `device_id`를 막지 않지만 `_`로 시작하는 `device_id`는 발급하지 않으므로 충돌을 없애고 JSON 브리지(`uns/v1/{group}/{edge}/_node/...`)와 규칙을 맞춘다. `TopicMapper.map`은 `_`로 시작하는 `device_id`를 거부하며, 키 소비처는 이 랩의 `UnsToKafkaDemo`와 테스트뿐이고 데모 데이터만 있어 별도 키 마이그레이션은 하지 않는다.
- **레거시 `uns/{group}/{edge}/{metricPath}` 경로**: `uns/v1/...`와 함께 유지하지 않는다. 브리지 첫 슬라이스 이후 이 경로로 발행하는 코드가 없고(전환은 ADR-0004 §4.1에 기록됨), 조직 저장소 중 구독하는 곳도 없으며, ADR-0004 §2에는 2026-06 실험 기록으로만 남긴다. 네임스페이스 표준의 `uns/#` 읽기 ACL은 `uns/v1/...`도 포함한다.
- **Kafka egress의 계층 인코딩 (B)**: Kafka egress는 네임스페이스 표준 §2.1의 계층 인코딩 (A)와 노드 수준 메시지만 지원하며, 인코딩 (B)와 Muninn 피드는 범위 밖이다(2026-12-14 결정). Kafka에서 (B)를 필요로 하는 소비자가 없으며, 현재 Kafka 소비자는 이 랩의 `UnsToKafkaDemo`와 테스트뿐이다. `TopicMapper.map`이 (B) 토픽을 받아도 Kafka 경로는 별칭 없는 메트릭을 건너뛰고(Muninn은 별칭을 보내지 않는다), 상태를 디바이스별이 아니라 엣지별로 보관하며, `governed_definition` 검사도 없어 JSON 브리지가 이미 하는 일을 반복하고 `VERIFIED` 게이트를 우회한다. 나중에 Muninn 데이터를 Kafka에서 써야 하는 소비자가 생기면, 어느 소비자가 필요로 하는지, ISA-95 형식의 Kafka 토픽 이름이 필요한지, 거버넌스를 통과한 최신 상태만 필요한지 거부 레코드와 전이도 필요한지의 세 가지 사실로 결정한다.

미결:
- 없음.

## 10. 구현 상태

이 계약의 1차 범위는 순수 코어 `JsonBridgeCore`(`yggdrasil.sparkplug.uns` 패키지, 값 표현은 `JsonValues`)에 구현되어 있다. `SparkplugToJsonBridge`에는 MQTT 연동만 두며, 수신 메시지를 디코딩해 코어에 전달하고 반환된 메시지를 발행한다. 발행 클라이언트에는 `uns/v1/_bridge/{bridgeId}`의 retained Will로 `{"v":1,"online":false}`가 설정되며, 연결 시 `{"v":1,"online":true}`를, 정상 종료 시 `online:false`를 발행한다.

**구현함**
- `uns/v1/{group}/{edge}/{device|_node}/{metricPath}` 토픽으로 발행한다.
- 값 메시지에 §4 필드와 값 표현 규칙을 적용한다.
- `_status`를 값 메시지보다 먼저 발행한다.
- NBIRTH마다 `generation`을 새로 부여한다.
- NDEATH와 DDEATH 수신 시 마지막 값을 `seq` 없이 STALE 상태로 재발행한다.
- 수락된 birth가 없는 상태(NBIRTH 이전, NDEATH 이후, 디바이스는 DDEATH 이후 다음 DBIRTH 이전)의 DATA는 거부한다.
- 현재 NBIRTH와 `bdSeq`가 다른 NDEATH는 무시한다.
- 제어·정의 메트릭, `is_historical` 값, Bytes/구조체 타입, `+` 또는 `#`가 포함된 이름은 발행하지 않는다.
- `governed_definition`의 SHA-256을 보고한다.

**아직 구현하지 않음**
- 없음. 선택 사항인 격리 토픽과 마운트한 레지스트리 재검증은 §10.6에서 구현했다.

**계약과의 차이**
- NBIRTH 페이로드에 타임스탬프가 없으면 브리지 로컬 카운터를 붙여 `generation`이 `{edge}@untimed-{n}`이 된다.

단위 테스트 `JsonBridgeCoreTest`와 `JsonValuesTest`(21개)에서는 모든 페이로드가 Tahu 인코더와 디코더를 거치며, §8 시나리오 1, 4, 5, 6, 14, 20, 21을 검증한다. 시나리오 13은 상태 토픽과 페이로드 단위 테스트로 검증했고, 실제 HiveMQ CE 브로커에서도 정상 종료 뒤와 프로세스 강제 종료 뒤에 새 구독자가 retained `{"v":1,"online":false}`를 수신함을 확인했다. 시나리오 2와 18의 전체 필드 집합(메타데이터가 변경 없이 전달되고 누락된 필드는 생략된다)은 합성 단위 테스트로 검증한다. Muninn 게이트는 시나리오 2에 한해 실제 Muninn 입력에서 Uncertain `Rpm`이 품질 `192`와 `uaStatusCode` `0x40000000`을 유지하는지 확인하며, 시나리오 18은 합성 입력으로만 검증한다. 시나리오 7과 8은 §10.1에서, 시나리오 9~12는 §10.2에서, 시나리오 15~18은 §10.3에서, 시나리오 19는 §10.4에서 다룬다. `scripts/run-json-bridge-muninn-gate.sh` 게이트는 2026-12-13에 실제 Muninn 입력으로 노드 경로(NDATA)와 `--device` 모드의 디바이스 경로(DBIRTH/DDATA) 양쪽에서 시나리오 2, 3, 5, 10, 13, 14, 15, 16, 19도 검증했다. 절차와 기록은 `docs/reproduce/json-bridge-muninn.md`에 정리했다. 시나리오 1, 6, 18, 20은 `--hierarchy` 사용 여부와 무관하게 Muninn이 그 입력을 만들 수 없어 단위 테스트의 합성 발행자 검증으로 남는다. 시나리오 1은 한 엣지에 디바이스 둘이 필요하지만 Muninn 프로세스 하나는 디바이스 하나만 발행하고 둘은 클라이언트 ID가 충돌하며, 시나리오 6은 NDEATH 뒤 다음 NBIRTH 전의 DATA가 필요하지만 Muninn은 NDEATH를 발행하고 연결을 끊는다. 시나리오 18은 `Quality` 없는 샘플이 필요하지만 Muninn은 항상 `Quality`와 `ua_statuscode`를 붙이고, 시나리오 20은 DDEATH가 필요하지만 Muninn은 DDEATH를 보내지 않는다.

### 10.1 `seq` 순서 처리 (2차 범위)

11차 범위에서 이 절의 규칙 일부가 바뀌었으며, 서로 다른 부분은 §10.10을 적용한다.

2차 범위로 `JsonBridgeCore`에 엣지별 `seq` 순서 처리가 구현되어 있다.

- `seq`가 실리는 DBIRTH, NDATA, DDATA, DDEATH 메시지에 엣지 단위로 적용한다. NBIRTH를 수신하면 다음 기대 `seq`를 NBIRTH의 `seq` + 1(규격을 따르는 엣지라면 1)로 설정하고 재정렬 창을 비운다. NDEATH에는 `seq`가 없다.
- `seq`는 0..255 범위에서 순환한다. 기대 `seq`와의 차이를 256으로 나눈 나머지에 따라 다음과 같이 처리한다.
  - 0: 다음 순서 메시지이므로 바로 적용하고, 이어서 순서가 맞는 대기 메시지도 차례로 적용한다.
  - 1..127: 기대 `seq`보다 앞서 있으며, 메시지는 재정렬 창에서 대기한다. 같은 `seq`가 다시 도착하면 브리지는 두 메시지의 세션과 내용을 비교한다(§10.10).
  - 128..255: 중복이거나 해당 누락이 이미 선언된 뒤에 도착한 메시지이며, 그 값은 버린다. 현재 세션의 늦게 도착한 DBIRTH나 DDEATH는 여전히 적용될 수 있다(§10.10).
- 누락이 선언되면 먼저 `_status`의 `counters.seqGaps`를 1 늘리고 `_status`를 발행한다. 누락된 메시지의 내용은 알 수 없으므로 엣지의 모든 LIVE 값을 STALE(`SEQ_GAP`)로 다시 발행한다. 이미 STALE인 값에는 기존 사유가 유지되어 `DDEATH` 사유가 `SEQ_GAP`으로 가려지지 않는다. 이어서 기대 `seq`를 가장 가까운 대기 메시지로 옮기고 대기 중인 메시지를 순서대로 적용한다. 따라서 대기 메시지에 포함된 메트릭은 같은 단계에서 STALE에 이어 다시 LIVE로 표시된다. 이후 새 샘플이 들어오면 각 메트릭은 다시 LIVE 상태가 된다.
- DDEATH 이후 종료된 디바이스의 DATA 메시지는 거부하지만 그 메시지도 `seq` 번호 하나를 차지하므로 누락으로 보지 않는다.
- NDEATH가 수락되면 종료된 세션에 속한 대기 메시지는 모두 폐기한다.
- `seq`가 없는 메시지는 순서를 매길 수 없으므로 도착한 대로 적용한다.

재정렬 창 기준은 Sparkplug 규격에서 가져온 값이 아니라 브리지의 선택이다. 기본값 기준으로 누락 뒤에 대기하는 메시지가 16개를 넘거나, 가장 오래된 대기 메시지의 대기 시간이 500 ms에 이르면 누락을 선언한다. 두 값은 `JsonBridgeCore.Settings`(`windowMessages`, `windowMillis`)로 설정하고 실행 인자 `--window-messages=<n>`과 `--window-millis=<n>`으로 바꿀 수 있다(§10.8). 메시지 개수 한도는 절반 범위 안에 머물도록 1..127이어야 하고, `windowMillis`는 양수여야 한다. `SparkplugToJsonBridge`는 `windowMillis / 5`(최소 10 ms, 기본값 기준 100 ms)마다 타이머로 `JsonBridgeCore.tick()`을 호출하므로 엣지 송신이 멈춰도 누락이 선언된다.

birth 없이 `seq`가 초기화되는 경우(시나리오 9)는 §10.2에서 다룬다.

수동 시계를 쓰는 `JsonBridgeSeqTest`(12개 테스트)를 추가해 기존 테스트와 합쳐 총 33개이다. 시나리오 7(재정렬 창 시간 경과와 메시지 개수 한도 초과에 따른 누락, 이후 다음 샘플에서의 복구)과 시나리오 8(중복 폐기, 재정렬 창 안에서의 순서 복원, 255에서 0으로의 순환)을 검증한다. 변이 점검에서는 코어의 순서 처리를 끄면 새 테스트 중 6개가 실패하고, 기존 `DDEATH` 사유를 유지하는 규칙을 제거하면 1개가 실패한다. 임시 HiveMQ CE 브로커에서 진행한 실제 점검에서는 합성 엣지가 NBIRTH, NDATA `seq` 1, NDATA `seq` 3을 보낸 뒤 전송을 멈추자 약 500 ms 뒤 브리지가 `seqGaps`가 1인 `_status`를 발행하고, 두 값 모두 STALE(`SEQ_GAP`)로 발행한 뒤 `seq` 3의 `Rpm` 값을 LIVE로 발행했다.

### 10.2 인증서 복구 (3차 범위)

11차 범위에서 이 절의 규칙 일부가 바뀌었으며, 서로 다른 부분은 §10.10을 적용한다.

3차 범위에서는 `JsonBridgeCore`와 `SparkplugToJsonBridge`에 aware 인증서 기반 복구가 추가되었다. 적용 대상은 birth 없는 `seq` 초기화(시나리오 9), 브리지 재시작(시나리오 10), 이전 세션의 DBIRTH 인증서(시나리오 11), NDEATH 이후 재시작(시나리오 12), 브로커 재연결이다.

**초기화 의심**
- 재정렬 창으로 설명되지 않는 `seq`는 NBIRTH 유실에 따른 초기화 의심으로 분류된다. 기대 `seq`보다 재정렬 창 메시지 한도(16)를 초과해 뒤처진 경우와, `seq`가 0 또는 1이면서 기대 `seq`보다 16을 초과해 앞선 경우가 이에 속한다.
- 기대 `seq`보다 16 이하로 뒤처진 메시지는 기존과 같이 중복으로 폐기되므로, 255에서 0으로의 순환과 재정렬 창 내부의 재정렬 동작은 변하지 않는다.
- 초기화가 의심되면 `counters.seqGaps`가 1 증가하고, `ready`가 false인 `_status`가 먼저 발행된다(실시간 트래픽이 수신 중이므로 `online`은 true로 유지된다). 엣지의 모든 LIVE 값은 STALE(`SEQ_GAP`)로 전환되며, 이미 STALE인 값은 기존 사유 그대로 유지된다. 대기 중인 메시지는 폐기되고, 인증서가 도착할 때까지 엣지의 DATA는 모두 폐기된다.
- 코어는 래퍼 측에 `$sparkplug/certificates/spBv1.0/{group}/NBIRTH/{edge}`와 `.../DBIRTH/{edge}/+` 재구독을 전달하며, 다시 구독하면 retained 인증서가 재전송된다.
- 복구가 길어질 때의 경보 수준 상향은 `JsonBridgeCore`에 구현되었다(§10.5). `recoveryMillis`(기본 30초) 안에 인증서 NBIRTH가 도착하지 않으면 `_status`를 `recovery.overdue`가 `true`인 상태로 한 번 다시 발행한다. 기한 초과 경보 자체는 새 인증서 요청을 일으키지 않으며, 값은 이전 사유를 유지한 채 STALE 상태로 남는다.

**인증서 규칙**
- 세대는 인증서 NBIRTH로 정해진다. 브리지가 이미 기록한 세대(엣지와 NBIRTH 페이로드 타임스탬프)와 같으면 기존 세대를 유지한다. 다르면 인증서의 `bdSeq`와 정의 digest로 새 세대를 열고, 이전 세션의 별칭과 종료된 디바이스 기록을 지운다. 어느 경우든 실시간 DATA가 도착하기 전까지 값은 STALE, `ready`는 false로 남는다. 기대 `seq`는 인증서가 아니라 실시간 메시지로 정한다. 첫 실시간 DATA를 따르거나, 대기 중에 이 세션의 실시간 메시지를 이미 받았다면 그 마지막 메시지 다음 번호로 정한다.
- 인증서는 엣지가 복구 중인 동안(브리지 시작, 재연결, 초기화 의심)에만 세션을 연다. 실시간 NBIRTH 이후에는 세션을 판정하고 이름을 확인하는 데에만 사용한다(§10.10). 인증서로 복구한 세션에서 첫 실시간 메시지가 도착한 뒤에도 DBIRTH 인증서와 더 새로운 세션의 NBIRTH 인증서는 계속 받아들인다. 자세한 내용은 아래 "브로커 재연결"에서 설명한다.
- DBIRTH 인증서는 엣지의 인증서 NBIRTH가 확보될 때까지 보류된다. 페이로드 타임스탬프가 인증서 NBIRTH보다 엄격히 이른 DBIRTH 인증서는 폐기되며, 실시간 DBIRTH가 수신될 때까지 그 디바이스의 DDATA는 거부된다. 타임스탬프가 같으면 유효하다. 유효한 DBIRTH 인증서가 수신되면 값은 발행되지 않고 디바이스의 메트릭 별칭만 등록된다. 둘 중 하나라도 타임스탬프가 없으면 DBIRTH 인증서를 적용한다.
- 브리지가 연결되거나 재연결된 뒤 인증서만 수신된 상태에서는 `_status`의 `online`이 JSON `null`, `ready`가 false로 발행된다. 인증서는 NDEATH 이후에도 유지되므로 인증서만으로 엣지의 온라인 상태를 확정할 수 없다. 첫 실시간 메시지가 도착하면 `online`과 `ready`가 모두 true로 전환된다.

**브리지 재시작**
- §5의 순서를 따른다. 먼저 래퍼가 `uns/v1/{group}/#`를 구독해 300 ms 동안 새 메시지가 도착하지 않을 때까지(최대 3 s) retained 메시지를 수집한 뒤 구독을 해제한다.
- 이어 `JsonBridgeCore.restore`에서 엣지마다 `_status`(`online`은 `null`, `ready`는 false, 기존 세대, `bdSeq`, 정의 digest, `seqGaps` 카운터 유지)를 먼저 재발행하고, 그다음 LIVE 값을 `seq` 없이 STALE(`BRIDGE_RESTART`)로 재발행한다. 이미 STALE인 값은 기존 사유 그대로 유지된다.
- 이 절차가 끝난 뒤에야 `uns/v1/_bridge/{bridgeId}`에 `online:true`가 발행되며, 그다음 `spBv1.0/{group}/#`보다 먼저 `$sparkplug/certificates/spBv1.0/{group}/#`를 구독한다.

**브로커 재연결**
- 브리지는 두 MQTT 연결을 직접 관리한다(`MqttLink`). Paho 1.2.5의 자동 재연결은 쓰지 않는다. 프로세스 내 모든 클라이언트가 재시도 지연을 공유하고, 연결이 열린 채 브로커가 응답을 멈춰도 감지하지 못하기 때문이다.
- 끊어진 연결은 1초마다(`RETRY_MILLIS`) 새 클라이언트로 다시 연다. 브리지는 CONNACK, SUBACK, PUBACK을 최대 10초(`WAIT_SECONDS`) 기다리며, 응답이 없으면 연결을 포기하고 새로 연다. PUBACK을 받지 못한 메시지는 새 연결에서 다시 보내므로 소비자가 같은 메시지를 두 번 받을 수 있다.
- **연결 끊김 알림**: 열려 있던 입력 연결이 끊기면 값이 STALE로 바뀌고 상태가 한 번 발행된다. 연결 시도가 실패하면 아무것도 발행하지 않으므로 브로커를 쓸 수 없는 동안 발행을 기다리는 메시지가 늘지 않는다.
- 구독 클라이언트의 연결이 끊기면 `JsonBridgeCore.disconnected`가 값을 즉시 STALE로 표시하고, 재정렬 창에서 대기 중인 메시지는 더 이상 발행하지 않는다. 재연결되면 복구 대기(§10.5)가 다시 시작된다.
- 시작 시 retained 출력을 읽는 도중 구독 연결이 끊기면 읽은 내용을 버리고 다시 읽는다. 5회 시도 후에는 시작이 실패한다. retained 출력을 끝까지 읽고 STALE로 다시 발행하기 전에는 `online:true`를 발행하지 않는다.
- 재연결 뒤 브로커가 실시간 토픽을 거부하면 브리지는 1초마다 다시 요청한다. 시작 시 거부가 5회 시도 동안 이어지면 시작이 오류로 끝난다. 인증서 필터만 거부되면 브리지는 로그를 남기고 계속 진행한다. `seq` 초기화 의심에 따른 인증서 요청은 브로커가 허용할 때까지 1초마다 반복한다.
- 페이로드 시각이 브리지가 알고 있는 세대의 NBIRTH보다 이른 인증서 NBIRTH는 바로 적용하지 않는다. 이는 최신 retained 메시지를 잃은 브로커가 돌려준 이전 세션의 것일 수도 있고, 브리지가 실시간 NBIRTH를 놓친 사이 시계가 되돌아간 엣지(예: 배터리 백업 시계가 없어 1970년으로 시작하는 엣지)의 새 세션일 수도 있다. 브리지는 (1) 같은 토픽의 메시지는 순서가 유지되므로 알고 있는 세대의 인증서 뒤에 도착하거나, (2) 두 NBIRTH 사이 시각의 실시간 메시지가 5초 동안 계속 도착하거나, (3) `recoveryMillis` 안에 알고 있는 세대의 인증서가 도착하지 않고 실시간 메시지가 도착하면 이를 따른다. 그전까지 값은 STALE 상태를 유지한다. (1)의 경우 알고 있는 NBIRTH보다 시각이 이르지 않은 실시간 메시지는 두 세션 중 어느 쪽에나 속할 수 있으므로 최대 5초 동안 발행하지 않는다.
- 브리지는 실시간으로 보고 떠난 최근 32개 세대를 기억한다. 그중 한 세대의 인증서 NBIRTH는 시각과 무관하게 무시한다. 다만 알고 있는 세대의 인증서보다 뒤에 도착했거나, 알고 있는 세대 자체가 인증서로만 알려졌고 더 최신이면 무시하지 않는다. 어느 인증서도 따르지 않으면 값은 STALE 상태로 남고 복구 경보(§10.5)가 대기 상태를 보고한다. 마지막으로 알려진 상태가 오프라인인 엣지에는 경보가 발생하지 않으며, 그 엣지의 DATA는 `dataWithoutBirth`(§10.7)에 집계된다. 실시간 NBIRTH는 항상 받아들인다.
- 브리지가 시계가 되돌아간 세션을 따르면 시각으로 DBIRTH가 어느 세션에 속하는지 더 이상 알 수 없으므로, 해당 엣지의 모든 디바이스 이름과 별칭을 버리고 인증서를 다시 요청한다. 디바이스의 값은 해당 인증서나 다음 실시간 DBIRTH와 함께 돌아온다. 이런 세션에서는 디바이스마다 마지막에 도착한 DBIRTH 인증서를 적용한다. 처음 요청한 인증서에 브리지가 방금 떠난 세대의 NBIRTH가 포함되어 있으면 브리지는 그 세대로 돌아간다. 그 이후에는 인증서가 도착한 순서에 따른다.
- 구독 클라이언트가 재연결되면 `JsonBridgeCore.reconnected`에서 메모리 상태를 기준으로 재시작과 같은 절차가 적용되며(LIVE 값의 STALE(`BRIDGE_RESTART`) 전환, `online` 미확정, 인증서 NBIRTH 대기), 래퍼가 다시 구독한다.
- 재연결 후에는 브리지 연결이 끊긴 사이 엣지가 다른 정의로 재시작했을 수 있으므로, 인증서 NBIRTH나 실시간 NBIRTH가 도착하기 전까지 해당 엣지의 DATA를 거부한다. 따라서 브로커가 인증서를 보관하지 않으면 다음 실시간 NBIRTH가 도착할 때까지 값이 STALE로 유지되며, 복구 경보(§10.5)가 대기 상태를 알린다.
- 이 대기 중이거나 브리지 재시작 또는 `seq` 초기화 의심에 따른 대기 중에 도착한 실시간 DBIRTH나 DDEATH는 보류한다. 보류한 메시지는 인증서 NBIRTH가 도착할 때 그 NBIRTH보다 오래되지 않은 경우에만 적용한다. 보류한 메시지보다 최신이 아닌 DBIRTH 인증서는 무시한다.
- 대기 중에 도착한 시각 없는 실시간 DBIRTH는 세션을 알 수 없으므로 보류하지 않는다. 이는 앞서 보류한 해당 디바이스 DBIRTH의 이름도 무효로 하며, 이후 그 디바이스의 DBIRTH 인증서는 다음 실시간 DBIRTH가 도착할 때까지 무시한다.
- 재연결이나 `seq` 초기화 의심 이전에 알고 있던 별칭은 더 이상 사용하지 않는다. 노드 별칭은 실시간 NBIRTH나 NBIRTH 인증서로 다시 설정하고, 디바이스 별칭은 해당 디바이스의 다음 DBIRTH나 DBIRTH 인증서로 다시 설정한다. 그전까지 별칭만 담긴 메트릭은 발행하지 않는다. 이미 LIVE 값을 가진 디바이스의 이름을 DBIRTH 인증서가 바꾸면 그 값은 STALE이 된다. 재연결 전에 브리지가 DDEATH를 적용한 디바이스는 같은 세대 안에서는 실시간 DBIRTH나 그 DDEATH보다 새로운 인증서가 도착할 때까지 종료 상태를 유지한다. 다른 세대에서는 그 DDEATH를 따지지 않는다.
- 브로커가 먼저 전송된 디바이스 메시지보다 DBIRTH 인증서를 앞서 보낼 수 있다. 따라서 이런 인증서는 보류해 두었다가 해당 DBIRTH 이후에 전송된 그 디바이스의 첫 DATA가 도착할 때 적용하며, 그 이전 DATA는 기존에 알던 이름으로 읽는다. 디바이스의 실시간 DBIRTH나 DDEATH와 같거나 그보다 이른 DBIRTH 인증서는 무시한다.
- 한 디바이스의 인증서는 생성된 순서대로 도착한다. 따라서 디바이스의 DBIRTH 인증서 가운데 시각과 무관하게 가장 마지막에 도착한 인증서가 유효하다. 시각이 더 늦은 인증서 뒤에 다른 인증서가 도착하면 엣지 시계가 되돌아갔거나 브로커가 순서를 섞은 것이다. 브로커가 최신 인증서를 유지하므로 브리지는 이때 인증서를 한 번 더 요청한다. 디바이스의 실시간 DBIRTH에 해당하는 인증서가 도착하기 전까지 브리지는 그 디바이스의 다른 모든 DBIRTH 인증서를 무시한다. 해당 인증서가 도착하면 그보다 먼저 도착한 인증서는 폐기한다. 실시간 DBIRTH가 도착했을 때 이미 도착해 있던 인증서는 시각과 `seq`가 모두 더 나중이 아니면 폐기한다. `seq`는 DBIRTH 인증서보다 나중이지만 시각은 더 이른 DATA는 디바이스의 이름을 이미 알고 있으면 그 인증서의 이름을 사용하지 않는다. 이름을 모르면 알맞은 인증서나 실시간 DBIRTH가 도착할 때까지 그 인증서의 이름을 사용한다.
- 브로커가 이전 세션의 인증서를 먼저 보내고, 실시간 메시지가 도착한 뒤에 현재 세션의 인증서를 보낼 수도 있다. 이때 브리지는 더 새로운 세대를 열고 값을 STALE로 표시하며, 그 NBIRTH 이후에 전송된 디바이스 DBIRTH와 DDEATH는 유지한다. 인증서 NBIRTH보다 먼저 전송된 실시간 메시지는 새 세대로 발행하지 않는다. 두 인증서 사이에 도착한 값은 이전 세대를 가지며, 브리지는 더 새로운 인증서가 올 때까지 이를 감지하지 못한다(한계).
- 인증서 NBIRTH가 더 새로운 세대를 열면 그 NBIRTH보다 오래된 실시간 메시지는 이전 세션에 속하며 적용되지 않는다. 값이 다시 LIVE가 된 뒤에 이런 메시지가 도착하면 현재 세션의 메시지가 도착할 때까지 값은 STALE(`BRIDGE_RESTART`)로 바뀐다. 5초 동안 이런 오래된 메시지만 도착하면 엣지의 시계가 되돌아간 것이며, 브리지는 이를 다시 따르고 새 `seq` 기준을 잡는다. 이때 그 5초 동안 도착한 각 디바이스의 마지막 DBIRTH나 DDEATH가 디바이스의 이름을 설정하거나 디바이스를 종료하지만, 그 값은 발행하지 않는다.
- 엣지가 인증서를 기다리는 동안 이미 아는 세션의 `bdSeq`를 가진 NDEATH가 오면 엣지를 오프라인으로 표시하지만, 다른 세대의 인증서 NBIRTH는 계속 받아들인다. 다른 `bdSeq`를 가진 NDEATH는 모두 보류해 두었다가 인증서 NBIRTH가 도착하면 그 `bdSeq`와 일치하는 것만 적용하고 나머지는 버린다. 다시 시작된 엣지가 같은 `bdSeq`를 반복할 수 있으므로, 재연결이 다시 일어나면 보류해 둔 NDEATH는 버린다.
- 대기 중에 이번 세션의 실시간 메시지가 도착했다면 마지막 메시지의 다음 번호가 기대 `seq`가 된다. 그렇지 않으면 첫 실시간 메시지가 이를 정한다. 그 첫 메시지보다 먼저 전송되었으나 뒤에 도착한 DBIRTH나 DDEATH도 여전히 디바이스의 이름을 바꾸거나 디바이스를 종료한다. 이런 DBIRTH의 값은 발행하지 않는다. 그 DBIRTH의 이름이 다르면 디바이스의 LIVE 값은 이전 이름으로 읽혔기 때문에 STALE(`BRIDGE_RESTART`)이 된다. 그 DBIRTH가 도착하기 전까지는 이전 이름으로 LIVE 상태를 유지한다(한계).
- 한계: 엣지 시계가 밀리초 단위로만 되돌아가고 그 시간 안에 이전 세션과 새 세션의 메시지나 인증서가 엇갈리면, 브리지가 둘을 항상 구분하지는 못하며 디바이스의 다음 DBIRTH가 도착할 때까지 이전 세션의 이름으로 값이 발행될 수 있다.
- 발행 클라이언트가 아직 전송하지 못한 출력은 순서가 유지되는 대기열에 쌓였다가 재연결 뒤에 전송된다. 값이 STALE이 되면 같은 토픽의 미전송 LIVE 메시지는 대기열에서 제거한다. 그렇지 않으면 최신이 아닌 것으로 이미 확인된 값이 나중에 LIVE로 나갈 수 있기 때문이다. 브리지 토픽의 `online:true`는 대기열이 모두 빈 뒤에야 발행하며, 그전까지 소비자는 값을 최신으로 간주해서는 안 된다.

**브리지 선택과 한계**
- 초기화 의심 판별 기준(기대 `seq`보다 16을 초과해 뒤처지거나 `seq`가 0 또는 1이면서 16을 초과해 앞선 경우)은 브리지의 선택이다.
- 미확정 상태의 `online`을 JSON `null`로 표기하는 방식도 브리지의 선택이다. 계약에는 "미확정"으로만 규정되어 있다.
- 재시작 시 이미 STALE인 값의 기존 사유를 유지하는 규칙(`SEQ_GAP`과 같은 기준) 역시 브리지의 선택이다. 계약 본문에는 모든 토픽이라고 적혀 있다.
- 기대 `seq`보다 16 이내로 뒤에 머무는 재시작된 스트림은 중복처럼 보일 수 있다. 브리지는 연속으로 여러 메시지가 뒤에 있거나 인증서가 다음 세션을 나타낼 때까지 이러한 메시지를 버린다(§10.10).
- 큰 순방향 누락이 발생한 뒤 한참 지나 도착한 메시지로 잘못된 초기화 의심이 발생할 수 있다. 이 경우 인증서 왕복이 한 번 추가로 발생하며 기존 세대는 유지된다.
- 실제 브로커 실측에서 새 브리지를 시작했을 때 aware 확장의 인증서 NBIRTH가 실시간 NBIRTH보다 먼저 도착해, 실시간 NBIRTH의 `_status` 앞에 `online`이 `null`인 `_status`가 한 건 먼저 발행된다.

`JsonBridgeRecoveryTest`의 12건을 포함해 브리지 테스트는 모두 45건이다. 여기에는 시나리오 9(초기화 의심, 더 새로운 인증서의 새 세대 전환, 동일 세대 유지, 재정렬과 순환 동작 유지, 실시간 NBIRTH로 복구 종료), 시나리오 10(재시작 출력, 인증서 수신 전 DATA 거부, DBIRTH 인증서의 별칭 복원, 첫 실시간 DATA 기준점 설정), 시나리오 11(이전 DBIRTH 인증서 폐기, 동일 타임스탬프 유효 처리), 시나리오 12(인증서만으로 엣지가 온라인이 되지 않음), 재연결, 복구 구간 밖 인증서 미적용이 포함된다. 변이 점검에서는 초기화 의심을 끄면 3건, DBIRTH 타임스탬프 규칙을 제거하면 1건, 인증서 수신 뒤 값을 STALE로 유지하지 않으면 1건, 재시작 시 이미 STALE인 값도 다시 표시하면 1건이 실패한다. Sparkplug Aware Extension 4.33.4를 적용한 임시 HiveMQ CE 브로커에서도 실제로 점검했다. 시나리오 10에서는 두 번째 브리지 인스턴스가 첫 번째 인스턴스의 retained 값을 STALE(`BRIDGE_RESTART`)로 재발행하고, 인증서의 세대를 적용해 `online`을 `null`로 두고, 별칭만 담긴 DDATA를 DBIRTH 인증서로 해석해 LIVE `seq` 3으로 발행했다. 시나리오 9에서는 `seq` 40 뒤에 엣지가 `seq` 0을 보내자 브리지가 `seqGaps` 1과 STALE(`SEQ_GAP`) 값을 발행하고 엣지의 인증서를 다시 구독한 뒤, 기존 세대를 유지한 채 `seq` 1과 2를 LIVE로 발행했다. 재연결 점검에서는 브로커 컨테이너 재시작 뒤 STALE(`BRIDGE_RESTART`) 출력이 발행 클라이언트의 재연결까지 대기열에 남아 있다가 전송되었고, 다음 실시간 DATA로 값이 LIVE로 복귀했다.

### 10.3 입력 프로필과 digest 판정 (4차 범위)

4차 범위는 `JsonBridgeCore`에 입력 프로필과 digest 판정을 추가한다(시나리오 15~18).

**설정**
- 브리지는 엣지마다 `EdgeProfile`(`governed` 또는 `generic`, 허용 digest 집합, `ref`, `version`)을 설정에 고정한다. 목록에 없는 엣지는 `generic`으로 동작한다.
- `SparkplugToJsonBridge`는 생성자에서 입력 프로필을 받는다.
- `EdgeProfile.load`는 `{"edges": {"<edge>": {"profile", "allowed", "manifests", "ref", "version"}}}` 형식의 설정 파일을 읽는다. 목록의 각 `manifest.json`(설정 파일 기준 상대 경로, Muninn이 검증에 쓰는 같은 레지스트리)은 자신의 `contentSha256`을 허용 digest 집합에 더한다. 항목이 `ref`와 `version`을 비워 두면 첫 번째 `manifest.json`이 그 값을 채운다.
- 브리지는 digest를 소문자로 비교한다.

**판정과 차단**
- 브리지는 모든 NBIRTH, 인증서 NBIRTH, 재시작 시점에 digest를 판정한다. 정의가 없으면 `MISSING`, 허용 digest 집합이 없으면 `UNCONFIGURED`, 그 외에는 `VERIFIED` 또는 `MISMATCH`로 판정한다. `_status.profile`과 `_status.definition`(관측 digest, 허용 digest 집합, 판정 결과, `ref`, `version`)이 이 결과를 보여 준다.
- 브리지가 `governed` 엣지를 `VERIFIED` 외의 결과(`MISSING`, `UNCONFIGURED` 포함)로 판정하면 그 세대의 새 값을 차단하고(DATA는 `seq`를 그대로 소비한다), `ready`를 `false`로 둔다. 또한 그 엣지의 이전 값을 원래 `definitionSha256`과 세대를 유지한 채 `STALE`(`DIGEST_MISMATCH`)로 다시 발행한다.
- 재시작 뒤에도 브리지는 인증서 NBIRTH를 현재 설정과 대조해 판정하므로, 바뀐 허용 digest 집합은 같은 방식으로 엣지를 차단한다.
- `generic` 엣지에서는 브리지가 판정 결과만 기록하고 아무 값도 차단하지 않는다. 빠진 필드는 생략하며 `Quality` 192를 따로 만들지 않는다.

**`governed` 샘플 검사**
- `governed` 엣지의 샘플(DBIRTH와 DATA 값)은 `Int32` 타입의 `Quality`(192, 0, 500 중 하나)와 `UInt32` 타입의 `ua_statuscode`를 모두 갖춰야 한다. 조건에 맞지 않으면 브리지는 샘플을 거부하고 `rejectedSamples` 카운터를 1 올리며, 토픽의 직전 값이 `LIVE`이면 `STALE`(`MISSING_METADATA`)로 다시 발행한다. 이후 올바른 샘플이 들어오면 브리지는 토픽을 다시 `LIVE`로 돌린다. 예외로 `Quality`와 `ua_statuscode`가 둘 다 없는 Q-wire v1 결측 판독값은 거부하지 않고(W3에 따라 상태를 받았을 때만 포함한다) 결측(`"value": null`과 `missing_reason`)으로 발행해 이전 값을 더는 쓰지 않으며(W5), 형식이 잘못된 `Quality`나 `ua_statuscode`가 들어 있는 결측 판독값은 여전히 거부한다.
- `governed` DATA의 이름과 타입이 이번 세대의 birth(디바이스별 DBIRTH, `_node`의 NBIRTH) 선언에도 없고 `VERIFIED` 정의 멤버에도 없으면 브리지는 샘플을 거부하고 `notInBirth` 카운터를 1 올린다. 브리지는 NBIRTH의 정의 JSON에서 정의 멤버(이름과 타입)를 읽고, Muninn의 egress 검사와 같이 Tahu 타입 이름으로 비교한다. 타입이 선언과 다르면 브리지는 미선언으로 본다.
- 카운터가 바뀌면 브리지는 그 메시지의 값보다 먼저 `_status`를 발행한다. 브리지는 `rejectedSamples`와 `notInBirth` 카운터를 다음 NBIRTH와 재시작 이후로도 유지한다.

**브리지 선택과 이후 범위**
- 브리지 선택: 브리지는 `governed` 차단 시 이미 `STALE` 상태인 값을 포함해 그 엣지의 모든 값을 `STALE`(`DIGEST_MISMATCH`)로 다시 발행한다. 엣지가 다시 온라인에 올라온 상태에서 이전 NDEATH 사유를 남기면 오해를 부르기 때문이다.
- 브리지 선택: 계약에 `MISSING`과 `UNCONFIGURED`용 별도 사유가 없으므로 브리지는 두 경우에도 `DIGEST_MISMATCH`를 쓴다.
- 4차 범위에서 미루었던 마운트한 레지스트리 재검증(§6 선택 항목)과 선택 격리 토픽 `uns/v1/_quarantine/...`은 §10.6에서 구현했다.

`JsonBridgeProfileTest`(11개)를 더해 브리지 테스트는 총 56개이다. 이 테스트들은 시나리오 15(허용 digest 집합 밖의 digest, 허용 digest 집합 없는 `governed`, 정의 없는 NBIRTH, 새 허용 digest 집합으로 재시작), 시나리오 16(두 digest를 함께 둔 롤아웃, `DIGEST_MISMATCH` 없음, 새 정의 멤버 발행), 시나리오 17(`Quality` 누락, 형식 오류 `Quality`, `ua_statuscode` 누락), `notInBirth`(알 수 없는 이름, 다른 타입의 정의 멤버, DBIRTH가 선언한 이름), 시나리오 18(`generic` 발행자), `manifest.json`을 포함한 설정 파일을 다룬다. 변이 점검에서 차단을 끄면 4개, 메타데이터 검사를 끄면 2개, `notInBirth` 검사를 끄면 1개, 모든 digest를 `VERIFIED`로 판정하면 3개 테스트가 실패한다. 임시 HiveMQ CE 브로커에서 `manifest.json`으로 허용 digest 집합을 채운 설정 파일을 불러와 실제 동작도 확인했다. 허용 정의를 담은 NBIRTH에 브리지는 `VERIFIED` 판정과 `quality` 192인 `LIVE` 값을 발행했고, `Quality`가 빠진 샘플에는 `rejectedSamples`를 1로 올리고 값을 `STALE`(`MISSING_METADATA`)로 다시 발행했다. 이어 다른 정의로 rebirth를 보내자 브리지는 `MISMATCH`와 `ready` `false`를 기록하고 이전 값을 원래 digest 그대로 `STALE`(`DIGEST_MISMATCH`)로 다시 발행했으며, 다음 샘플은 발행하지 않았다.

### 10.4 사라진 메트릭 정리 (5차 범위)

11차 범위에서 이 절의 규칙 일부가 바뀌었으며, 서로 다른 부분은 §10.10을 적용한다.

5차 범위는 `JsonBridgeCore`에 새 birth에서 사라진 메트릭과 디바이스를 다루는 규칙(시나리오 19)을 추가한다. 브리지는 세 가지 방식으로 토픽을 사라진 상태로 표시한다.

- **사라짐 표시 (1) DBIRTH 누락**: 디바이스의 DBIRTH가 선언하지 않은 그 디바이스의 모든 값 토픽을 브리지는 즉시 STALE(`NOT_IN_BIRTH`)로 다시 발행하고 사라진 상태로 표시한다. 브리지는 같은 세대 안의 디바이스 rebirth에도 이 규칙을 적용한다.
- **사라짐 표시 (2) 새 세대 후보**: 새 세대가 열리면(실시간 NBIRTH 또는 새 세대를 여는 인증서 NBIRTH), 브리지는 이전 세대의 모든 값 토픽을 후보로 둔다. 새 세대의 어떤 birth도 선언하지 않고 `vanishMillis` 안에 샘플도 갱신하지 않은 후보는 `tick()`이 STALE(`NOT_IN_BIRTH`)로 다시 발행하고 사라진 상태로 표시한다. NBIRTH가 값을 선언하지 않는 Muninn(§2)에서는 NDATA가 토픽을 갱신하므로 토픽이 STALE이 되지 않는다. 이 규칙은 새 세대에서 DBIRTH를 받지 못한 디바이스도 다룬다.
- **사라짐 표시 (3) 인증서 DBIRTH 누락**: 같은 세대에서 재연결한 뒤처럼 브리지가 인증서로만 DBIRTH를 알 때, 이 DBIRTH에서 빠진 디바이스의 모든 값 토픽은 그 디바이스의 다음 DATA부터 방식 2와 마찬가지로 후보가 된다.
- **다시 선언된 이름**: 이후 실시간 또는 인증서 birth가 후보이거나 사라진 토픽의 이름을 다시 선언하면, 그 birth 자체의 값이 거부되거나 엣지가 차단된 경우에도 해당 토픽은 더 이상 후보나 사라진 상태가 아니다. 기존에 STALE(`NOT_IN_BIRTH`)이던 값은 STALE(`BRIDGE_RESTART`)로, 엣지가 차단된 경우에는 STALE(`DIGEST_MISMATCH`)로 다시 발행한다.
- **적용하지 않는 DBIRTH**: 알려진 것보다 최신인 현재 세션의 DBIRTH는 자신의 DDEATH 뒤에 도착하거나 앞선 NBIRTH가 유실되어 중복처럼 보이는 등 브리지가 적용하지 않는 경우에도 위 규칙대로 값의 이름을 선언한 것으로 본다. 세션을 연 인증서 NBIRTH보다 오래된 DBIRTH는 다음 메시지로 어느 세션이 이어지는지 드러날 때까지 선언한 값의 정리만 미룬다.
- **한계: 순서가 뒤바뀐 두 세션의 메시지**: 재연결이나 새 실시간 NBIRTH 이후에 브로커는 새 세션에도 `seq`가 맞는 이전 세션의 메시지를 전달할 수 있다. 브리지는 시각과 인증서로 이를 구분한다(§10.10). 이것만으로 충분하지 않으면 엣지가 해당 메트릭을 다시 발행할 때까지 오래된 값이 LIVE로 표시될 수 있다.
- **사라진 토픽 정리**: 토픽을 사라진 상태로 표시한 시각부터 `vanishMillis`가 지나면 브리지는 빈 retained 메시지로 해당 토픽을 지운다. 다만 그전에 샘플이 토픽을 LIVE로 되돌리거나 birth가 이름을 다시 선언하면 지우지 않는다. 아직 판정되지 않은 DBIRTH가 해당 토픽을 명시하는 동안에는 그 토픽이 지워지지 않는다. 브리지가 재시작하면 복원된 STALE(`NOT_IN_BIRTH`) 값의 대기 시간은 처음부터 다시 시작한다.
- **대기 시간 선택**: 대기 시간 `vanishMillis`는 브리지의 선택 사항이며 `SparkplugToJsonBridge`가 받는 `JsonBridgeCore.Settings`(`vanishMillis`)와 실행 인자 `--vanish-millis=<n>`으로 설정한다(§10.8; 기본값 60초, 양수여야 한다).
- **오프라인·복구·차단 중 보류**: 엣지가 오프라인(NDEATH 이후), 복구 중(인증서, 실시간 DATA 대기), 차단 상태(`DIGEST_MISMATCH`)일 때 브리지는 어떤 토픽도 사라진 상태로 표시하지 않는다. 값 자체가 이미 STALE인 이유를 알려 주기 때문이다. 다만 브리지는 이미 표시한 토픽은 대기 시간이 끝나면 그대로 지운다.

수동 시계를 쓰는 `JsonBridgeVanishTest`(8개 테스트)를 추가해 브리지 테스트는 총 64개이다. 이 테스트는 새 DBIRTH에서 빠진 메트릭(표시 후 한 번만 지움), 제때 샘플이 갱신하지 않은 이전 세대 메트릭, 다시 돌아온 사라진 메트릭(지우지 않음), 새 세대에 DBIRTH가 없는 디바이스, 메트릭을 선언한 NBIRTH(유지), 오프라인 엣지, 차단 상태 엣지, 매개변수 검사를 다룬다. 변이 검사에서는 DBIRTH 규칙을 빼면 1개, 복귀 처리를 빼면 1개, 오프라인이나 차단 중에 표시하게 두면 2개, 확인된 후보 제거를 빼면 3개 테스트가 실패한다. 임시 HiveMQ CE 브로커에서 일반 MQTT 클라이언트가 코어 출력을 발행하고 대기 시간을 1초로 둔 실제 동작 확인에서는 `Level`이 빠진 DBIRTH 뒤에 새 구독자가 `Level`을 STALE(`NOT_IN_BIRTH`) retained 메시지로 받았고, 대기 시간이 지난 뒤 코어가 내보낸 빈 retained 메시지를 발행하자 새 구독자는 더 이상 `Level`을 받지 않았으며 `Temp`와 `_status`는 남아 있었다.

### 10.5 복구 지연 경보 (6차 범위)

6차 범위는 `JsonBridgeCore`에 §5의 복구 지연 경보(초기화 의심 후 정해진 시간 안에 엣지가 복구되지 않으면 경보 수준을 높이는 규칙)를 구현한다.

- **복구 시작과 상태 표시**: 초기화가 의심되거나 브리지 재시작(`JsonBridgeCore.restore`), 브로커 재연결(`JsonBridgeCore.reconnected`)로 엣지가 인증서 NBIRTH를 기다리는 동안 `_status`에 `recovery` 객체가 실린다. `recovery`는 대기를 시작한 브리지 시계 시각(에포크 밀리초)인 `since`와 불리언 `overdue`를 담으며, 처음에는 `overdue`가 `false`이다.
- **기한 초과와 재발행**: 인증서 NBIRTH 없이 `recoveryMillis`가 지나면 `tick()`이 `overdue`를 `true`로 바꾼 `_status`를 한 번 다시 발행한다. `since`는 대기 시작 시각을 유지하고 `ready`는 `false`로 남는다.
- **복구 종료**: 인증서 NBIRTH가 적용되거나, 실시간 NBIRTH가 오거나, 현재 세션의 NDEATH가 도착하면(엣지가 오프라인으로 확인되어 더 복구할 것이 없다) 대기가 끝난다. 다음 `_status`에서 `recovery`가 사라지며, `recovery`가 없는 `_status`는 인증서를 기다리지 않는 상태이다.
- **대기 시간과 브리지 선택**: `recoveryMillis`는 `JsonBridgeCore`의 생성자 매개변수이다(기본값 30초, 양수여야 한다). `SparkplugToJsonBridge`는 기본값을 쓰거나 `recoveryMillis`를 받는 생성자를 쓸 수 있으며, 기존 타이머가 이미 `tick()`을 주기적으로 호출한다. `JsonBridgeMain`은 어느 위치에나 둘 수 있는 선택 옵션 `--recovery-millis=<n>`(양수 밀리초)으로 이 값을 지정한다(`JsonBridgeMain [--recovery-millis=<n>] <broker> <group> <bridgeId> [<profiles.json>]`). 잘못된 값이나 알 수 없는 `--` 옵션은 사용법 오류(종료 코드 2)이다. 계약은 경보 수준을 높인다는 점만 정하므로 `recovery {since, overdue}`의 이름과 형태, 30초 기본값, 추가 단계 없이 대기·초과 두 단계만 두는 점은 브리지의 선택이다. 기한이 지나도 브리지는 인증서 요청을 다시 보내지 않으며, 값은 기존 사유의 STALE 상태로 그대로 둔다.
- **오프라인 엣지 제외**: 마지막으로 알려진 상태가 오프라인인 엣지는 복구를 시작하지 않는다. 브리지가 NDEATH를 받았거나 재시작 때 retained `_status`의 `online`이 `false`(JSON `false`이며 `null`이 아님)였고, 그 뒤 실시간 메시지가 오지 않은 경우이다. 이런 엣지에는 브리지 재시작(`JsonBridgeCore.restore`)이나 브로커 재연결(`JsonBridgeCore.reconnected`) 때 `recovery` 필드를 싣지 않으므로 경보도 발생하지 않는다. 인증서 NBIRTH는 NDEATH 뒤에도 남기 때문에 인증서만으로는 오프라인 상태가 풀리지 않는다. 첫 실시간 메시지(실시간 NBIRTH 또는 인증서 뒤 실시간 DATA)가 도착하면 오프라인 상태가 끝나고, 그다음 재연결부터는 다시 복구를 시작한다. retained `online`이 `null`이면 브리지가 상태를 몰랐던 것이므로 여전히 복구를 시작한다. retained `online` `false`를 마지막으로 알려진 오프라인 상태로 보는 점은 브리지의 선택이다.
- **birth 없는 DATA**: 마지막으로 알려진 상태가 오프라인인 엣지가 birth 없이 다시 DATA를 보내는 상황은 이제 보고된다. 이런 DATA는 기존 NDEATH 규칙대로 birth가 올 때까지 그대로 거부되지만 `counters.dataWithoutBirth`(§10.7)에 계수되고 `_status`가 재발행되며, DATA는 birth가 아니므로 `online`은 `false`로 남는다.

수동 시계를 쓰는 `JsonBridgeRecoveryAlarmTest`(6개 테스트)를 추가해 브리지 테스트는 총 70개이며, `mvn test`는 이제 171개 테스트를 실행한다. 이 테스트는 실시간 세션에서 `recovery`가 없고 `tick()`이 아무것도 알리지 않는 경우, 초기화 의심 뒤 `since`가 실리고 `recoveryMillis` 1 ms 전에는 초과되지 않았다가 정확히 도달한 시점에 한 번만 초과를 알린 뒤 인증서 NBIRTH로 해제되는 경우를 검증한다. 또한 인증서 없는 재시작 뒤 기한 초과가 실시간 NBIRTH로 해제되어 `ready`가 `true`가 되는 경우, 재연결 뒤 제한 시간 안에 인증서가 도착해 초과되지 않는 경우, 복구 중 NDEATH가 대기를 끝내는 경우, 매개변수 검증도 다룬다. 변이 검증에서는 인증서 NBIRTH에서 복구를 끝내지 않으면 2개 테스트가 실패하고, 재시작과 재연결에서 복구를 시작하지 않으면 2개 테스트가 실패한다. 2026-12-14에는 Sparkplug Aware Extension이 없어 인증서가 오지 않는 eclipse-mosquitto 2.1.2 브로커에 엣지 `E1`의 retained LIVE `_status`와 LIVE 값을 두고 실동작을 확인했다. `JsonBridgeMain`이 시작되자 `_status`는 `online` `null`, `ready` `false`, `recovery.overdue` `false`로, 값은 STALE(`BRIDGE_RESTART`)로 다시 발행되었다. 30.07초 뒤에는 같은 `since`에 `recovery.overdue`가 `true`인 `_status`가 다시 발행되었다.

오프라인 엣지 제외와 `--recovery-millis`는 `JsonBridgeRecoveryAlarmTest`의 추가 테스트 4건과 새 `JsonBridgeMainArgsTest` 3건으로 검증한다. `JsonBridgeRecoveryAlarmTest`에는 이미 오프라인인 엣지의 재시작(복구 없음, 경보 없음, 실시간 NBIRTH는 정상 동작), retained `online` `null`의 복구 유지, NDEATH 뒤 재연결 시 복구 없음, 인증서로는 오프라인 상태가 끝나지 않지만 실시간 DATA로는 끝나는 경우를 추가해 브리지 테스트가 74건이 되었다. `JsonBridgeMainArgsTest`는 기본 대기 시간, 어느 위치에나 오는 옵션, 사용법 오류를 확인하며, `mvn test` 전체는 이제 178건을 실행한다. 변이 확인에서는 재시작 때 무조건 복구를 시작하게 바꾸면 1건, NDEATH를 받은 엣지를 재연결 때 오프라인으로 표시하지 않으면 1건, 실시간 DATA에서 오프라인 상태를 끝내지 않으면 1건이 실패했다. 2026-12-14에는 Sparkplug Aware Extension이 없는 eclipse-mosquitto 2.1.2 브로커에서 retained `_status`가 `online` `false`인 엣지 `E1`과 `online` `true`인 엣지 `E2`를 두고 `JsonBridgeMain ... --recovery-millis=3000`으로 실동작을 확인했다. `E1`의 `_status`는 `online` `null`에 `recovery` 없이 돌아왔고 뒤이은 13초 동안 추가 발행이 없었다. `E2`는 `recovery.overdue` `false`를 받은 뒤 3.04초 뒤에 `recovery.overdue` `true`를 받았다.

### 10.6 격리 토픽과 레지스트리 재검증 (7차 범위)

7차 범위는 `JsonBridgeCore`와 `EdgeProfile`에 §6의 선택 항목 두 가지인 격리 토픽과 마운트된 레지스트리와 대조하는 재검증을 구현하며, 둘 다 기본값은 꺼짐이다.

- **격리 토픽 켜기**: `JsonBridgeCore.Settings`에 `quarantine`(기본값 `false`)을 추가한다. `JsonBridgeMain`은 위치에 관계없이 새 플래그 `--quarantine`을 받으며, 전체 사용법은 `JsonBridgeMain [--recovery-millis=<n>] [--quarantine] <broker> <group> <bridgeId> [<profiles.json>]`이다. `SparkplugToJsonBridge`에는 `JsonBridgeCore.Settings`를 받는 생성자를 둔다.
- **격리 메시지**: `governed` 엣지가 차단되면(판정이 `VERIFIED`가 아닐 때) 브리지가 원래 버릴 값(차단된 세대의 NBIRTH, DBIRTH, NDATA, DDATA)을 `uns/v1/_quarantine/{group}/{edge}/{device|_node}/{metricPath}`에 non-retained, QoS 1로 발행한다. 메시지는 일반 값 메시지 형식에 `state` `QUARANTINED`, `quarantineReason` `DIGEST_MISMATCH`, 차단된 세대, 그리고 `definitionSha256`에 거부된 관측 digest를 싣는다. 격리는 retained 값 토픽을 바꾸지 않고 기존 `STALE`(`DIGEST_MISMATCH`) 값을 유지한다. `_status`는 여전히 먼저 발행한다.
- **격리 범위와 브리지 선택**: 격리 값은 `Quality`/`ua_statuscode` 검사와 birth 포함 여부 검사를 건너뛰고 어떤 카운터도 바꾸지 않는다(거부된 내용을 점검용으로 복사해 두는 용도이다). digest로 차단된 값만 격리하며, `VERIFIED` 엣지에서 `MISSING_METADATA`나 `notInBirth`로 거부된 샘플은 격리하지 않는다. `generic` 엣지는 차단되지 않으므로 격리도 일어나지 않는다. 인증서도 격리하지 않는다. 계약은 토픽만 정하므로 `QUARANTINED`와 `quarantineReason` 필드 이름은 브리지의 선택이다. ADR-0009 DLQ와 마찬가지로 삭제가 아니라 격리이며, retained 메시지가 아니므로 그 시점에 구독하지 않은 소비자는 받지 못한다.
- **레지스트리 재검증 켜기**: 설정 파일에서 엣지별로 `"verifyRegistry": true`를 지정한다. `manifests`가 필요하고 `allowed` 목록은 없어야 한다(허용 digest는 모두 레지스트리 쌍에서 나와야 한다). 각 manifest 경로는 이름이 `manifest.json`인 파일이어야 한다.
- **검증 규칙과 시점**: 레지스트리 쌍은 `recipe/<ref>/<version>/recipe-setpoints.yaml`(기준 정의 바이트이며 파일 이름은 불투명하다)과 같은 디렉터리의 `manifest.json`이다. 기준 정의 바이트의 SHA-256이 manifest의 `contentSha256`과 정확히 일치하고(Muninn의 `ProvenanceVerifier`와 같은 비교이므로 manifest의 대문자 digest는 실패한다) 관측된 digest와도 같을 때 검증을 통과한다. 설정을 읽을 때 한 번 확인하고(`EdgeProfile.load`가 검증에 실패한 쌍을 거부하므로 `JsonBridgeMain`이 종료 코드 2로 종료한다), 이후 실시간 NBIRTH, 인증서 NBIRTH, 브리지 재시작의 모든 digest 판정마다 디스크에서 파일을 다시 읽어 확인한다.
- **판정과 상태 표시**: 관측된 digest가 허용 집합에 있더라도 레지스트리 쌍이 더는 검증을 통과하지 못하면(바이트 변경, manifest 변경, 파일 누락) `MISMATCH`로 판정하고 `governed` 엣지는 §10.3과 같이 차단한다. `_status.definition`에는 `registry`(`VERIFIED` 또는 `FAILED`)가 추가되며, 재검증이 켜져 있고 관측된 digest가 허용 집합에 있을 때만 실린다. 롤아웃 중에는 각 digest를 자기 쌍과 대조한다. 쌍이 다시 검증을 통과하면 다음 판정은 `VERIFIED`가 된다. `registry` 필드 이름은 브리지의 선택이다.

테스트는 `JsonBridgeQuarantineTest`에 11건을 추가해 브리지 테스트가 85건이 되었고, `JsonBridgeMainArgsTest`는 3건(`--quarantine`과 값이 붙은 플래그를 사용법 오류로 다루는 경우 포함)을 유지해 `mvn test`는 189건을 실행한다. 격리 테스트는 기본 꺼짐, 차단된 NBIRTH와 NDATA의 non-retained 발행 및 retained 값의 `STALE` 유지, 메타데이터 미검사 및 카운터 미변경, 디바이스 값의 DBIRTH 별칭 해석, `VERIFIED` 엣지와 `generic` 엣지의 미격리를 확인한다. 레지스트리 테스트는 정상 쌍 통과, 시작 후 기준 파일 변경 시 다음 birth 차단, manifest 누락과 대문자 digest 실패, 복구된 쌍의 `VERIFIED` 재통과, 재시작 시 재검증, 꺼짐 상태에서 `registry` 필드 부재, 설정 읽기 거부, 쌍 하나가 깨진 롤아웃을 확인한다. 변이 점검은 7건 모두 잡혔다(차단된 DATA 격리 제거 3건 실패, 격리에 메타데이터 검사 적용 2건, 레지스트리 검증 상시 통과 3건, 차단된 NBIRTH 격리 제거 2건, 격리 메시지 retained 발행 1건, 설정을 읽을 때의 쌍 검증 제거 1건, manifest 대소문자 무시 비교 1건). 2026-12-14 eclipse-mosquitto 2.1.2 브로커에서 `governed` 엣지 `E1`과 한 쌍의 `verifyRegistry` 설정으로 `JsonBridgeMain --quarantine`을 실시간 점검한 결과, 첫 NBIRTH에서 `_status`의 `result` `VERIFIED`, `registry` `VERIFIED`와 `LIVE` `Rpm` 값이 나왔다. 기준 파일을 덮어쓴 뒤 같은 정의 바이트로 보낸 다음 NBIRTH에서는 `result` `MISMATCH`, `registry` `FAILED`, `ready` `false`가 나왔고, retained `Rpm`은 이전 세대로 `STALE`(`DIGEST_MISMATCH`)를 재발행했으며, 새 NBIRTH 값과 다음 NDATA 값(`seq` 포함)은 `uns/v1/_quarantine/G1/E1/_node/Rpm`에 `QUARANTINED`로 발행되었다. 그 뒤 새 구독자는 retained `_bridge`, `_status`, `Rpm`만 받았고 `_quarantine` 아래에서는 아무것도 받지 않았다.

### 10.7 birth 없는 DATA 계수 (8차 범위)

8차 범위에서는 수락된 birth가 없어 거부되는 NDATA와 DDATA를 보고하도록 `JsonBridgeCore`를 변경하며, 거부 자체는 계약 §5 그대로 유지되어 값은 발행되지 않는다.

- **계수 대상과 제외**: 브리지에 상태가 없는 엣지(birth를 본 적이 없고 retained 출력과 인증서도 없는 경우), 오프라인이면서 복구 중이 아닌 엣지(NDEATH 이후 또는 재시작 시 마지막으로 알려진 상태가 오프라인인 경우), DDEATH 이후 다음 DBIRTH 전까지의 디바이스에서 온 DATA를 계수한다. birth 없는 DBIRTH와 DDEATH, 그리고 복구 중인 엣지(재시작, 재연결 또는 초기화 의심 뒤 인증서 NBIRTH를 기다리는 상태)의 DATA는 계수하지 않는다. 복구 중인 상황은 복구 경보(§10.5)가 이미 보고하기 때문이다.
- **보고와 발행 주기**: `_status.counters`에 `dataWithoutBirth`를 추가한다. 계수 대상 DATA가 올 때마다 1씩 늘어나며 `_status`는 엣지당 `STATUS_INTERVAL_MILLIS`(1초)에 최대 한 번 재발행된다. 직전 `_status` 발행 후 1초가 지나지 않았다면 보류되었다가 1초가 지난 뒤 `tick()`이 보류된 `_status`를 보낸다. 이 카운터는 `rejectedSamples`, `notInBirth`, `malformedMessages`와 마찬가지로 birth를 거쳐도 유지되며, 브리지 재시작 시 retained `_status`에서 복원된다. `seqGaps`는 새 실시간 NBIRTH와 함께 0부터 다시 시작한다.
- **상태가 없는 엣지**: 상태가 없던 엣지에는 새 상태가 만들어지며, 이 엣지의 `_status`는 `online` `null`(birth 미수신), `ready` `false`, 설정된 프로필을 가진다. `online`이 `null`이므로 이후 브리지가 재시작되면 §10.5의 `null` 규칙에 따라 복구가 시작되고, 인증서가 없으면 기한 초과 상태가 된다.
- **브리지 선택**: `dataWithoutBirth`라는 이름, 1초 주기, birth나 death가 아니라 DATA만 계수하는 기준, 그리고 `online`을 바꾸지 않는 동작(DATA는 birth가 아님)은 브리지 선택이다. Muninn 게이트 판정기(`scripts/check-json-bridge-muninn.py`)는 이제 네 카운터가 모두 `0`일 것을 기대한다.

수동 시계를 쓰는 `JsonBridgeDataWithoutBirthTest`에 8개 테스트가 추가되어 브리지 테스트는 93개, `mvn test` 전체는 197개가 되었고, `JsonBridgeCoreTest`의 2개 테스트(시나리오 6과 birth 이전 DATA)는 이제 빈 결과 대신 값이 발행되지 않음을 검증한다. 테스트는 실시간 세션의 0 보고, NDEATH 이후 계수와 1초 뒤 `tick()`의 보류 `_status` 단일 발행 및 후속 메시지의 즉시·보류 처리, 다음 birth 시 카운터 유지와 DATA 재개, 모르는 엣지의 `online` `null` 및 `recovery` 없는 `_status` 생성, DDEATH 이후 DBIRTH 전까지 디바이스 계수, birth 없는 DBIRTH·DDEATH 미계수, 복구 중(재시작·초기화 의심) 미계수, 오프라인 엣지 재시작 시 카운터 복원과 계수 지속을 다룬다. 변이 점검에서는 9개 변이가 모두 잡혔다(오프라인 엣지 미계수 3건 실패, 모르는 엣지 미계수 2건, 주기 제한 제거 4건, `tick()` 보류 `_status` 제거 1건, 복구 중 계수 1건, DDEATH 이후 디바이스 미계수 1건, birth 시 카운터 미유지 1건, 재시작 시 카운터 미복원 1건, birth·death 포함 계수 1건). 2026-12-14 eclipse-mosquitto 2.1.2와 `JsonBridgeMain`(generic)으로 진행한 실시간 확인에서는 `E1`이 NBIRTH, NDATA, NDEATH를 보낸 뒤 추가 NDATA 3건이 모두 거부되고 `_status`가 `dataWithoutBirth` 1, 2, 3과 `online` `false`로 재발행되었으며(발행기가 메시지마다 새 프로세스를 띄워 간격이 1초를 넘겼다), 브리지가 처음 본 엣지 `E2`의 NDATA 1건은 `online` `null`, `dataWithoutBirth` 1인 `E2` `_status`를 만들었다. 두 번째 실행에서 브리지를 `--recovery-millis=3000`으로 재시작하자 `E1`은 `recovery` 없이 카운터(2)를 복원해 다음 NDATA에서 3이 되었고, `E2`는 `recovery`가 시작되어 3초 뒤 기한 초과가 되었다.

### 10.8 대기 시간 실행 인자 (9차 범위)

9차 범위에서는 `JsonBridgeMain`에 재정렬 창과 사라진 메트릭 대기 시간을 설정하는 실행 인자 세 가지를 추가한다.

- **옵션과 사용법**: `--window-messages=<n>`(재정렬 창 메시지 개수 한도, 1..127, 기본 16), `--window-millis=<n>`(재정렬 창 대기 시간, 기본 500 ms), `--vanish-millis=<n>`(사라진 메트릭 대기 시간, 기본 60초)을 받는다. `--recovery-millis=<n>`과 `--quarantine`까지 합친 전체 사용법은 `JsonBridgeMain [--window-messages=<n>] [--window-millis=<n>] [--vanish-millis=<n>] [--recovery-millis=<n>] [--quarantine] <broker> <group> <bridgeId> [<profiles.json>]`이다.
- **인자 규칙과 설정**: 옵션은 어느 위치에나 둘 수 있으며 각 값은 양의 정수여야 한다. `--window-messages`가 127을 넘거나 int 범위를 벗어나면 인자 오류이며, `=<value>`가 없거나 숫자가 아니거나 알 수 없는 `--` 옵션이 들어와도 인자 오류로 처리해 종료 코드 2를 반환한다. `JsonBridgeCore.Settings`에는 `withWindowMessages`, `withWindowMillis`, `withVanishMillis`를 추가한다.
- **시작 로그와 게이트**: 시작 로그 한 줄에 재정렬 창 메시지 개수와 밀리초, 사라진 메트릭 대기 시간, 복구 대기 시간, 격리 설정을 모두 출력한다. 게이트는 옵션을 넘기지 않으므로 기본값으로 실행된다.

`JsonBridgeMainArgsTest`는 세 옵션(경계값 1과 127 포함)을 검증하는 테스트 1건과 추가 인자 오류 사례가 늘면서 3건에서 4건으로 증가했고, `mvn test`는 197건에서 198건이 되었으며 브리지 테스트는 93건으로 유지된다. 로컬에서 패키지와 CLI 테스트 97건이 통과했다. 변이 점검에서는 변이 3건이 각각 잡혔다(`--vanish-millis` 무시 시 1건 실패, 범위 초과 오류를 인자 오류로 바꾸지 않을 때 1건 실패, `--window-messages`의 int 오버플로를 잡지 않을 때 1건 실패). 2026-12-14에 eclipse-mosquitto 2.1.2 환경에서 위치 인자와 옵션을 섞어 `JsonBridgeMain --vanish-millis=2000 ... --window-millis=200 ... --window-messages=8`로 실행한 실시간 확인에서 시작 로그에 "window 8 messages / 200 ms, vanish 2000 ms, recovery 30000 ms, quarantine off"가 출력되었다. `Rpm`을 뺀 rebirth 뒤 `Rpm`은 새 birth 후 약 2.0초 시점에 STALE(`NOT_IN_BIRTH`)로 다시 발행되었고 2.04초 뒤에 지워졌다. 건너뛴 `seq`는 `SEQ_GAP`으로 선언된 뒤 대기 메시지가 적용되었으나, 도착 시각을 기록하지 않아 200 ms 창 자체는 실시간으로 측정하지 못했고 창 동작은 단위 테스트가 다룬다.

### 10.9 형식이 잘못된 DDATA 거부 (10차 범위)

11차 범위에서 이 절의 규칙 일부가 바뀌었으며, 서로 다른 부분은 §10.10을 적용한다.

10차 범위에서는 값을 하나라도 발행하기 전에 DDATA 전체에 대해 Muninn Q-wire v2 계약(`docs/contracts/upstream/q-wire-v2.md`)의 W22 규칙을 검사하도록 `JsonBridgeCore`를 변경하며, 이전에는 메트릭마다 `is_historical`만 따로 살피고 메시지 안의 샘플 번호는 비교하지 않았다.

- **검사 대상**: 어느 메트릭이든 `sample_stream`, `sample_seq`, `definition_sha256`, `sampled_at` 중 하나를 담고 있으면 해당 DDATA를 검사한다. `governed` 엣지에서는 `is_historical`이 참인 것만으로도 검사 대상이 되지만, `generic` 엣지에서는 그렇지 않다. `is_historical`은 일반 Sparkplug 필드이기도 해 Muninn이 아닌 발행자가 실시간 값과 섞어 보낼 수 있기 때문이다. NDATA와 birth는 검사하지 않으며, 이미 체결 결과 디바이스로 확인된 디바이스도 발행하는 값이 없으므로 검사하지 않는다. 네 속성 이름은 `generic` 엣지에서도 Q-wire v2의 이름으로 보므로, 같은 이름을 다른 뜻으로 쓰는 발행자의 DDATA는 거부된다. birth가 없어 거부되는 DATA는 §10.7에 따라 계수할 뿐 검사하지 않는다.
- **거부 조건**: 메트릭에 `sample_stream`이나 `sample_seq`가 없거나 메트릭마다 값이 다르거나 타입이 맞지 않는 경우, `sample_stream`이 소문자 UUID가 아닌 경우, `sample_seq`가 0에서 2^53 - 1 범위를 벗어난 경우, 메트릭마다 `is_historical`이 다른 경우, 또는 `is_historical`이 참이면서 `definition_sha256`이 없거나 메트릭마다 다르거나 현재 세션 정의의 SHA-256과 일치하지 않는 경우에 거부한다.
- **처리와 보고**: 메시지의 값은 하나도 발행하지 않으며, 메시지에 기존 값에 관한 유효한 정보가 없으므로 이미 발행된 값은 그대로 둔다. 메시지의 `seq`는 계속 반영해 시퀀스 공백이 생기지 않게 한다. `_status.counters`에 `malformedMessages`를 추가해 거부된 메시지마다 1씩 올리고 `_status`를 즉시 발행한다. 이 카운터는 birth가 다시 들어와도 유지되며, 브리지를 재시작할 때 retained `_status`에서 복원한다. 차단된 엣지에서도 집계하며, 격리가 켜져 있어도 이 메시지를 격리 토픽으로 보내지 않는다.
- **브리지 선택**: `malformedMessages`라는 이름, 메트릭이 아니라 메시지 단위로 집계하는 방식, `is_historical`에 대한 `governed` 조건은 브리지의 선택이다. Muninn 게이트 판정기(`scripts/check-json-bridge-muninn.py`)는 이제 다섯 개 카운터가 모두 `0`일 것을 요구한다.

`JsonBridgeMalformedDdataTest`는 테스트 16건, `JsonBridgeRecoveryTest`는 재연결(§10.2) 테스트 92건, `JsonBridgeVanishTest`는 사라진 토픽 테스트 29건, `BridgeConnectionLossTest`는 연결 끊김과 거부 테스트 13건, `BridgeReconnectToClosingBrokerTest`는 연결을 즉시 닫는 브로커 테스트 2건을 추가한다. 여기에 재연결, birth, 메시지 순서를 고정 시드로 무작위 조합하는 `JsonBridgeReconnectModelTest` 테스트 2건과 `JsonBridgeVanishModelTest` 테스트 3건이 더해져 당시 `mvn test`는 테스트 386건을 실행했다. 2026-12-29 측정에서는 `generic` 엣지 20개를 실제 Sparkplug Aware Extension 4.33.4를 적용한 HiveMQ CE에 직접 연결하고 브리지는 TCP 프록시를 거쳐 연결했으며, 브리지가 단절된 동안 모든 엣지가 다른 정의와 별칭으로 재시작했다. 아래 어느 경우에도 잘못된 LIVE 값은 나오지 않았다. 양쪽 연결 단절 6건 중 6건은 3.4초 안에, 구독 연결 단독 단절 6건 중 6건은 2.5초 안에 복구됐다. 브로커 재시작 5건 모두 엣지가 돌아온 뒤 1.8초 안에, 브로커 25초 일시 정지 2건 모두 6.0초 안에, 브로커 80초 중지 1건은 1.5초 안에 복구됐다. 엣지가 시각을 뒤로 돌린 채 재시작한 5회 모두 37초 안에 복구됐다. 인증서가 없는 HiveMQ CE에서는 다음 실시간 NBIRTH까지 값이 STALE로 유지됐고, 그 뒤 0.7초 안에 LIVE가 됐다. 비교하면 2026-12-28의 이전 코드는 단절 5건 중 4건에서 복구하지 못하고 잘못된 LIVE 값 11,255개를 발행했으며, 인증서가 없을 때는 단절 3건에서 새 값 32,526개를 이전 세대의 LIVE로 발행했다. 브로커 재시작에서 별도의 결함도 발견되었다. 시작 중인 브로커나 그 앞의 프록시가 연결을 수락한 즉시 닫으면 Paho 1.2.5의 연결 스레드가 종료되지 않고, 풀 스레드 16개가 모두 점유되면 브리지는 다시 연결하지 못한다. Muninn과 Forseti도 사용하는 `LateHangUpSockets`가 `tcp://`에서 이를 방지한다. W22에서는 확장이 적용된 같은 브로커에서 손상된 DDATA 6종이 각각 전체가 거부되고 집계되었으며, 정상 재전송은 현재 값으로 발행되지도 오류로 집계되지도 않았고, 앞뒤 정상 메시지는 seq 누락 없이 발행되었다.

### 10.10 메시지별 세션 판정 (11차 범위)

11차 범위에서는 새 클래스 `SessionJudge`가 엣지별로 도착한 실시간 메시지와 birth 인증서, 그리고 각각이 어느 세션(이전, 현재, 다음)에 속할 수 있는지 기록해 둔다. `JsonBridgeCore`는 모든 값을 발행하기 전에 `SessionJudge`로 확인한다. 재시작이나 Rebirth 이후에는 두 세션의 메시지가 섞여 도착할 수 있고, Sparkplug Aware 확장을 쓰면 birth 인증서가 실시간 birth보다 거의 항상 먼저 도착하기 때문이다(HiveMQ CE 실측: 정상 트래픽에서 8,000건 중 7,983건, 최대 18.9 ms 앞섬. 부하가 몰리면 최대 488 ms).

**전제**

- **단일 브로커 연결**: 브로커 하나, 엣지 연결 하나이며 토픽 내 순서가 유지된다. 클러스터, 브리지로 연결된 브로커, 공유 구독은 범위 밖이다.
- **재시작 전 간격**: 이전 세션의 마지막 메시지와 새 NBIRTH의 시각 차이가 5 ms를 넘는다. 2026-12-31 실제 Muninn 실측 결과 재연결 32회에서 최소 1,498 ms, 프로세스 재시작 22회에서 최소 2,732 ms였다. Rebirth에서 실측한 최솟값은 14 ms였다.
- **시계**: 한 세션에서 다음 세션으로 넘어갈 때 시각이 되돌아가지 않는다.

**규칙**

- **LIVE 조건**: 메시지가 현재 세션에 속함이 확인되고 해당 디바이스의 이후 메시지가 대기 중이 아닐 때만 값이 LIVE가 된다. 그렇지 않으면 `STALE` (`BRIDGE_RESTART`)이다. 새 `staleReason`은 추가하지 않았다.
- **새 샘플 없는 복귀**: 의심이 해소되면 브리지는 같은 값을 다시 LIVE로 발행한다. 그사이 대체되었거나 다른 사유로 STALE인 값은 복원하지 않는다.
- **판정 소요 시간**: 메시지가 순서대로 도착하면 마지막 메시지 이후 최대 재정렬 창 두 번(1,000 ms)과 `tick()` 한 번(100 ms) 이내, 즉 기본 설정으로 1.1 s 이내에 판정한다. 메시지가 순서와 다르게 도착하고 근거가 부족하면 다음 데이터가 올 때까지 값은 STALE로 남는다.
- **순서대로 도착한 메시지**: 순서대로 도착한 메시지는 그 순서대로 읽는다. 인증서가 해당 실시간 메시지보다 먼저 도착하더라도 순서 어긋남의 징후로 보지 않는다.
- **순서 어긋남의 징후**: 시각이 5 ms 넘게 되돌아가는 경우와 `seq`가 직전 값에 이어지지 않는 경우가 순서 어긋남의 징후이다.
- **실시간 세션의 인증서**: 브리지는 세션이 실시간 상태인 동안에도 다음 세션을 알아차리고 디바이스의 이름을 확인하기 위해 인증서를 사용한다. 인증서 이후 재정렬 창 안에 실시간 NBIRTH가 이어지지 않으면 초기화를 의심한다(§10.2).
- **birth 대기 중 DATA**: 브리지가 birth를 기다리는 동안 도착한 DATA는 즉시 발행하지 않는다. 기록을 유지해 두었다가, 늦게 도착한 NBIRTH를 통해 그 뒤를 잇는 것으로 확인되면 반영한다.
- **누락 이후 이름 확인**: 인증서가 있는 브로커에서는 `seq` 누락 이후 유실된 메시지 가운데 DBIRTH가 섞여 있을 수 있다. 브리지는 인증서를 다시 요청하며, 별칭만 담긴 DDATA는 이름이 확인될 때까지 대기한다. 한 디바이스당 최대 256건의 DDATA가 대기한다. 이 한계나 재정렬 창을 넘기면 해당 디바이스의 값은 STALE (`SEQ_GAP`)이 된다.
- **읽을 수 없는 메트릭**: 데이터 타입이 없는 메트릭은 읽을 수 없다. 메시지의 나머지 메트릭은 발행한다. 해당 메시지에서 `malformedMessages`가 1 증가하며, 메시지가 갱신하지 않은 해당 디바이스의 LIVE 값은 STALE (`MISSING_METADATA`)이 된다.
- **메시지 처리 실패**: 디코딩할 수 없는 실시간 메시지나 코어에서 발생한 예외로 더 이상 입력 연결을 닫지 않는다. `malformedMessages`가 1 증가하고 해당 엣지의 모든 LIVE 값이 STALE (`SEQ_GAP`)이 된다. 디코딩할 수 없는 인증서는 로그만 남긴다. `tick()`에서 발생한 예외는 해당 엣지에만 영향을 준다.
- **적체 한계**: 전송 대기 중인 출력 메시지가 100,000건에 이르면 브리지는 입력 연결을 끊는다. 적체된 메시지를 모두 보낸 뒤 다시 연결해 세션을 복구한다.
- **인증서 없는 브로커**: 실시간 메시지 기반 판정은 동일하게 동작한다. 인증서를 요청하는 단계는 응답이 없다. 재연결 후에는 다음 실시간 NBIRTH가 도착할 때까지 값이 STALE로 남는다.

**한계**

- **5 ms 이내 재시작**: 간격 전제가 성립하지 않으면 잘못된 세대에서 값이 LIVE가 되거나, 디바이스가 재시작 직전에 별칭을 다시 선언한 경우 잘못된 메트릭 이름으로 값이 LIVE가 되거나, 이전 세션의 값이 LIVE로 남거나, 다음 데이터가 올 때까지 값이 STALE로 남을 수 있다. Muninn 이외의 엣지는 사용하기 전에 실측해야 한다.
- **순서가 뒤바뀐 메시지**: 메시지가 최대 500 ms까지 순서가 뒤바뀌어 도착하면 다음 데이터가 올 때까지 잘못된 LIVE 값이 남을 수 있다. 새 시드로 생성한 무작위 이력 150,000건 가운데 9건에서 이 현상이 발생했으며, 이번 범위 이전 버전에서는 10,027건이었다.
- **이전 값의 LIVE 표시**: 같은 수준의 순서 어긋남에서 더 새 값이 도착했는데도 이전 값이 여전히 LIVE로 남아 있는 시간 비율은 네 가지 무작위 모델에서 최대 3.72%였다(이번 범위 이전에는 최대 8.13%).
- **값 숨김**: 세션이 확실하지 않은 동안 일부 시간에는 값이 STALE이 된다. 엣지가 매우 자주 재시작하는 모델들에서는 메시지가 순서대로 올 때 전체 시간의 0.09%~11.32%, 최대 500 ms까지 순서가 뒤바뀔 때 8.65%~36.67%였다(이번 범위 이전에는 각각 0.02%~12.57%, 6.79%~42.48%).
- **세션 번호 없음**: 메시지에는 세션 번호가 없으므로 내용과 순서가 같은 두 이력은 구별할 수 없다.
- **비용**: 메시지당 약 20~24마이크로초이다(이번 범위 이전에는 2~8마이크로초).

**소비자 지침**

- 출력을 제어나 인터록에 사용하지 않는다.
- 값의 `state`가 LIVE이고 해당 엣지의 `_status`에서 `ready`가 true이며 브리지 토픽에서 `online`이 true일 때만 그 값을 현재 값으로 취급한다.
- `generation`이 바뀔 때는 첫 번째 값만으로 동작하지 않고, 같은 세대의 샘플을 하나 더 기다린다.
- STALE은 "변동 없음"이 아니라 "알 수 없음"으로 취급한다. STALE 값은 새 샘플 없이 다시 LIVE가 될 수 있다.
- 전송이 드문 엣지에서는 값이 중요하고 마지막 샘플이 오래되었을 때 Rebirth를 요청한다. 새 birth가 현재 값을 보여 준다.

2026-12-31에 실제 브로커를 대상으로 브리지를 실행했다. HiveMQ CE와 Sparkplug Aware 확장 4.33.4의 `generic` 엣지 20개에서는 양쪽 연결 끊김 6회, 구독 끊김 6회, 브로커 재시작 22회, 일시 중지 2회, 중지 1회, 시계를 되돌린 엣지 재시작 5회에서 잘못된 LIVE 값이 나타나지 않았다. 모든 값이 복귀했다. 브로커 재시작 후에는 1.6 s 이내, 끊김 후에는 2.4 s 이내, 시계를 되돌린 뒤에는 34 s 이내였다. 인증서가 없을 때는 끊김 5회 모두에서 다음 실시간 NBIRTH까지 값이 STALE로 남았고, 그 뒤 0.6 s 이내에 복귀했다. 실제 Muninn에서도 재연결 24회와 프로세스 재시작 22회에서 잘못된 LIVE 값은 나타나지 않았다. Muninn 게이트(`scripts/run-json-bridge-muninn-gate.sh`)는 노드와 `--device` 경로 모두 통과했다.

`mvn test`는 이제 730개 테스트를 실행하며, 그중 599개가 `uns` 패키지에 속한다. 새로 추가된 테스트는 `JsonBridgeOrdersTest`, `JsonBridgeRestartOrdersTest`, `JsonBridgeCertificateFirstTest`, `JsonBridgeQuietEdgeTest`, `JsonBridgeDoubtfulValueTest`, `JsonBridgeUnreadableMetricTest`, `JsonBridgeScrambledTest`이다. `JsonBridgeScrambledTest`는 고정 시드로 무작위 메시지 순서 10,000건을 실행해 잘못된 LIVE 값의 수가 늘어나면 실패하며, 그 상한은 0이 아니다. 모든 테스트가 통과한다고 해서 어떤 순서에서도 잘못된 값이 나올 수 없다는 뜻은 아니다.
