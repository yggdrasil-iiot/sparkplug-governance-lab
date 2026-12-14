# ADR-0009 — 상태 기반 UNS-Kafka 거버넌스 브리지 및 로그 압축 동형성

- 상태: **Accepted (개념 검증 PoC)**
- 일자: 2026-06-10
- 관계: ADR-0007 레지스트리를 런타임 적합성(Conformance) 검증 엔진으로 재사용. ADR-0004(상태 기반 별칭 해석)의 스트리밍 파이프라인 확장. 네임스페이스 표준(`namespace-standard.md` §2)의 ISA-95 계층을 엔터프라이즈 Kafka 토픽으로 투영. 소스 코드: `src/.../kafka/`, 데모: `UnsToKafkaDemo.java`.

## 1. 배경 및 맥락 (Context)
전사 UNS 아키텍처는 OT 도메인(Sparkplug/MQTT, RBE, 상태 수명주기)의 데이터를 엔터프라이즈 IT 분석 및 스트리밍 데이터 파이프라인(Kafka)으로 무손실 전송할 수 있어야 합니다. 

Sparkplug B는 상태 의존적(Stateful) 프로토콜로 NBIRTH에서 메트릭 별칭을 등록하고 NDATA에서는 별칭 기반 RBE 데이터만을 전송하는 반면, Kafka는 상태 비의존적(Stateless) 분산 로그 구조를 가집니다. 따라서 상태를 관리하지 않는 단순 포워딩 브리지는 메트릭 별칭을 역참조할 수 없으며 공정의 최신 전체 상태를 유지할 수 없습니다.

## 2. 아키텍처 결정 (Decision)
1. **상태 기반 복원 코어 (`UnsStateStore`)**:
   - 엣지 노드별 `Alias → Name` 매핑 테이블과 최종 수신값(Last-Known-Value)을 메모리에 누적 복원합니다.
   - NDATA(RBE)를 통해 변경된 메트릭만 도착하더라도, 브리지가 전체 메트릭의 최신 공정 상태를 조합하여 완전한 레코드를 생성합니다.
2. **Sparkplug RBE와 Kafka 로그 압축(Log Compaction)의 동형성 활용**:
   - 메시지 키를 메트릭 고유 식별자(디바이스는 `{device_id}/{metricPath}`, 노드 수준은 `_node/{metricPath}`)로 설정합니다.
   - Kafka의 Compacted 토픽을 활용함으로써, IT 소비자가 오프셋 0(from-beginning)부터 스트림을 읽더라도 전체 메트릭의 최신 상태를 즉시 복원할 수 있습니다. 이는 OT 상태 의미론을 IT 스트리밍 프리미티브로 완결성 있게 변환합니다.
3. **런타임 데이터 계약 검증 및 DLQ 격리**:
   - ADR-0007의 `DefinitionStore`를 런타임 적합성 게이트로 활용합니다.
   - 타입 불일치 또는 미등록 메트릭이 감지되면 주 데이터 파이프라인의 오염을 방지하기 위해 Dead Letter Queue(`uns.dlq`) 토픽으로 즉시 격리 라우팅합니다. (필드 누락 검증은 RBE 특성을 고려하여 NBIRTH 시점에만 수행)
4. **ISA-95 기반 Kafka 토픽 정규화**:
   - 네임스페이스 표준 §2(`group = Ent:Site:Area`, `edge = Line:Cell`) 규칙에 따라 Kafka 토픽명을 `uns.Ent.Site.Area.Line.Cell`로 매핑합니다.
5. **수명주기 상태 전이 전파**:
   - NBIRTH 수신 시 초기 상태를 확립하고, NDEATH 수신 시 데이터를 삭제하지 않고 STALE 톰스톤(Tombstone) 레코드를 발행하여 다운스트림 소비자가 설비 단절 상태를 인지하도록 합니다.

### 2.1 개정 (2026-12-14): 노드 수준 키

- 기존 `TopicMapper.recordKey`는 디바이스 메트릭에 `{device_id}/{metricPath}`, 노드 수준 메트릭에 `{cell}/{metricPath}`를 사용했습니다(셀은 이미 Kafka 토픽 `uns.{Enterprise}.{Site}.{Area}.{Line}.{Cell}`의 마지막 세그먼트입니다). 이제 노드 수준 메트릭은 예약 식별자 `_node/{metricPath}`를 사용하고, 디바이스 메트릭은 `{device_id}/{metricPath}`를 유지합니다. 이는 JSON 브리지가 `uns/v1/{group}/{edge}/_node/...`에서 사용하는 논리 식별자와 같습니다.
- 네임스페이스 표준 §3은 `device_id`의 전역 유일성을 요구하지만 셀 이름과 같은 `device_id`를 금지하지 않습니다. 기존 규칙에서는 셀 `GW3`에 `device_id`가 `GW3`인 디바이스가 있으면 노드 메트릭과 같은 키 `GW3/Rpm`이 같은 compacted 토픽에 들어가 compaction 시 나중 레코드만 남을 수 있었습니다. 실제 관측된 사례는 없으나 규칙상 가능했으며, `_`로 시작하는 `device_id`는 예약되어 발급하지 않으므로(§3) `_node`는 충돌하지 않습니다.
- `TopicMapper.map`은 입력에서 예약 디바이스 ID를 무시하는 JSON 브리지와 마찬가지로 `_`로 시작하는 `device_id`를 거부합니다.
- 조직 저장소 가운데 이 키를 읽는 곳은 이 랩의 `UnsToKafkaDemo`와 그 테스트뿐입니다. 옛 키로 기록된 레코드는 삭제 전까지 compacted 토픽에 남지만, 이 랩에는 데모 데이터만 있어 키 마이그레이션은 하지 않습니다.

### 2.2 개정 (2026-12-14): DLQ 키와 토픽 검증

- DLQ는 모든 라인과 셀이 함께 쓰는, compaction이 없는 단일 토픽 `uns.dlq`입니다. 이전에는 레코드가 메인 토픽과 같은 키 `{device_id 또는 _node}/{metricPath}`를 써서 서로 다른 셀의 노드 키(예: `_node/Rpm`)가 같아졌고, 값에는 그룹과 엣지가 남아 있었지만 키만으로는 어느 셀의 레코드인지 알 수 없었습니다. 이제 `TopicMapper.dlqKey`는 원본 Kafka 토픽을 앞에 붙여 `uns.{Enterprise}.{Site}.{Area}.{Line}.{Cell}/{device_id 또는 _node}/{metricPath}`(예: `uns.Acme.Busan.Press.L1.GW3/_node/Rpm`) 형식으로 만듭니다. Kafka 토픽 이름에는 `/`가 들어가지 않으므로 첫 번째 `/`가 토픽을 나눕니다. 메인 토픽 키는 바뀌지 않습니다.
- `TopicMapper.map`은 이제 Sparkplug 토픽 전체를 검사합니다. 네임스페이스는 `spBv1.0`이어야 하며, 메시지 유형은 노드용 `NBIRTH`, `NDEATH`, `NDATA`, `NCMD`(정확히 4개 세그먼트) 또는 디바이스용 `DBIRTH`, `DDEATH`, `DDATA`, `DCMD`(정확히 5개 세그먼트) 가운데 하나여야 합니다. 이전에는 세그먼트가 4개 이상인지만 확인해서, 디바이스 세그먼트가 붙은 노드 유형이나 알 수 없는 유형도 통과했습니다.
- 그룹, 엣지, 디바이스의 모든 계층 이름은 네임스페이스 표준 §3의 `[A-Za-z0-9_-]+`와 일치해야 하며, `:`는 계층 구분자로만 씁니다(디바이스는 여러 계층을 가질 수 있습니다). 이전에는 공백, `+`, `#`만 거부했고 `split`이 끝쪽 빈 조각을 버려서 `Acme:Busan:Press:`가 통과했으며, 계층 이름 안의 `.`도 허용되어(토픽은 계층을 `.`로 이어 붙입니다) 서로 다른 두 주소가 같은 Kafka 토픽 이름을 공유할 수 있었습니다. 이제 `UnsAddress` 생성자도 예약된 `_` 디바이스 접두사를 포함해 이 규칙들을 검사하므로, `map` 없이 직접 만든 주소에 `_node`라는 이름의 디바이스나 잘못된 계층 이름이 들어갈 수 없습니다. 이전에는 이 검사가 `map` 안에서만 동작했습니다.
- egress 브리지는 토픽이 매핑되지 않는 메시지를 이미 로그로 남기고 버리며(DLQ에 닿지 않습니다), 이 동작은 바뀌지 않았고 이제 더 많은 잘못된 토픽에 적용됩니다. 네임스페이스 표준 §3을 따르는 발행자는 영향을 받지 않습니다. DLQ 키를 읽는 코드는 이 랩의 `UnsToKafkaDemo`와 테스트뿐이므로 마이그레이션은 필요 없습니다.

### 2.3 개정 (2026-12-14): DLQ로 보낸 값과 마지막 값
- 2026-12-14에 로컬 `docker-compose.yml` 서비스(HiveMQ CE, `apache/kafka:3.7.1` 단일 노드 KRaft)와 `UnsToKafkaDemo`로 실동작을 점검하던 중 결함을 찾았습니다. `UnsStateStore`가 해석된 값을 모두 마지막 값 저장소에 넣었고, `RecordBuilder`가 DLQ로 보내는 값도 그대로 들어갔습니다. 데모에서 NDATA `seq` 3이 `Rpm`을 String `SENSOR_ERR`로 보내면 이 값은 DLQ로 갑니다. 그런데 NDEATH 때 `Rpm` tombstone이 이 String 값을 실어 보내면서 계약에 다시 어긋나 DLQ로 한 번 더 들어갔습니다. 메인 토픽에는 `_node/Rpm`의 STALE 레코드가 들어가지 않아, 엣지가 죽은 뒤에도 compaction된 메인 토픽을 읽는 소비자는 `Rpm` 1535.0(품질 GOOD)을 그대로 보았고 `_node/Running`만 STALE 레코드를 받았습니다.
- `learnBirth`와 `applyData`가 `keep` 조건 함수를 받도록 고쳤습니다. 브리지는 "값이 계약에 맞거나 계약이 없음" 조건을 넘깁니다. 두 메서드는 해석된 값을 여전히 모두 반환하므로 계약 위반 값은 계속 DLQ로 가고 birth 검사도 모든 birth 메트릭을 보지만, `keep`으로 유지한 값만 마지막 값 저장소에 들어갑니다. 따라서 마지막 값 저장소가 메인 토픽과 일치하며, NDEATH tombstone은 메인 토픽에 닿은 마지막 값을 싣습니다. 인자가 하나인 메서드는 그대로 남아 모든 값을 유지합니다.
- 계약에 맞지 않는 birth 값은 별칭을 여전히 학습하므로 나중에 그 별칭으로 들어오는 데이터는 해석되지만, 값 자체는 마지막 값 저장소에 들어가지 않습니다. 따라서 이후 계약에 맞는 값이 들어오지 않으면 NDEATH 때 그 메트릭의 tombstone은 쓰이지 않습니다. 이전 세션이 그 키로 메인 토픽에 남긴 레코드는 그대로 유지되며, 이는 rebirth에서 빠진 메트릭이 이전 메인 토픽 레코드를 그대로 두는 것과 같습니다.
- 수정 뒤 같은 데모를 다시 실행하자 NDEATH 때 메인 토픽에 `_node/Rpm` = 1535.0(타입 Double, 품질 STALE)과 `_node/Running` = false(품질 STALE) 레코드가 쓰였고 DLQ 레코드는 나오지 않았습니다.
- 같은 날 실동작 점검에서 앞선 개정(DLQ 키와 토픽 검증)도 함께 확인했습니다. 잘못된 토픽 다섯 가지(세그먼트가 5개인 알 수 없는 유형 `XDATA`, 디바이스 세그먼트가 있는 `NDATA`, 계층 이름에 `.`이 들어간 엣지 `L1.GW9`, 끝에 빈 디바이스 계층이 있는 `DBIRTH`, 예약 접두사가 붙은 디바이스 `_dev`)는 Kafka에 닿지 않고 로그로 기록되고 버려졌으며, `L1.GW9`의 Kafka 토픽은 만들어지지 않았습니다. 두 셀 `L1:GW3`과 `L1:GW4`가 각각 계약에 어긋난 `Rpm`을 보냈고, DLQ 키는 `uns.Acme.Busan.Press.L1.GW3/_node/Rpm`과 `uns.Acme.Busan.Press.L1.GW4/_node/Rpm`이었습니다.
- `UnsStateStoreTest`에 테스트 2건을 추가했습니다(거부된 데이터 값은 반환되지만 마지막으로 수락된 값이 남아 tombstone이 되는 경우, 거부된 birth 값이 별칭만 학습하고 저장되지 않는 경우). 전체 테스트는 203건에서 205건으로 늘었습니다. 변이 검사에서 모든 데이터 값을 다시 저장하도록 바꾸면 테스트 1건이 실패하고, 모든 birth 값을 다시 저장하도록 바꾸면 테스트 1건이 실패합니다.
- 디바이스 메시지와 파티션이 둘 이상인 경우는 확인하지 않았습니다.

## 3. 구현 제약 및 한계 명시
실무 엔터프라이즈 환경에서는 Confluent Schema Registry 및 Avro를 주로 활용하나, 본 PoC는 파일 기반 레지스트리 및 JSON 직렬화를 사용하여 독립적으로 검증 가능하도록 구성하였습니다. 검증 환경은 단일 노드 KRaft / 단일 파티션을 전제하며, MQTT의 전달 순서 보장을 기반으로 하므로 비순차 NDATA 재정렬 기능은 포함하지 않습니다 (전달 보증 수준: At-least-once).

Kafka egress는 인코딩 (A)의 노드 수준 메시지(`NBIRTH`/`NDATA`/`NDEATH`)만 구현하고 테스트했습니다. 디바이스 메시지도 토픽과 키는 매핑하지만 `UnsStateStore`가 별칭 표과 마지막 값을 디바이스별이 아니라 엣지별로 보관하므로, `DBIRTH`가 엣지의 노드 상태를 덮어쓰고, `NDEATH` tombstone이 디바이스 메트릭에도 `_node` 키로 기록되며, `DDEATH`가 엣지의 모든 메트릭을 그 디바이스의 키 아래 `STALE`로 표시합니다. 별칭이 없는 메트릭은 건너뛰며, 디바이스 수준의 상태 처리는 구현되지 않았습니다. DLQ는 여전히 compaction이 없는 단일 토픽 `uns.dlq`이며, 이제 키가 원본 Kafka 토픽으로 시작하므로(위 개정 참고) 서로 다른 셀의 레코드는 서로 다른 키를 갖습니다.

## 4. 결과 및 영향 (Consequences)
- **거버넌스 범위의 IT 경계 확장**: 메트릭 별칭 복원, 최신값 누적, 데이터 계약 검증, ISA-95 네임스페이스 투영이 엔터프라이즈 데이터 스트림까지 일관되게 보장됩니다.
- **이상 데이터 격리**: 계약 위반 데이터가 메인 분석 토픽으로 유입되지 않고 DLQ로 격리되어 데이터 파이프라인의 안정성이 유지됩니다.
- **스트리밍 최적화**: Kafka Log Compaction과 RBE의 정합을 통해 불필요한 전체 상태 폴링을 배제하고 이벤트 구동형 아키텍처를 구현합니다.

## 5. 관련 자산 및 링크
- 소스 코드: `src/main/java/yggdrasil/sparkplug/kafka/`
- 라이브 데모: `src/main/java/yggdrasil/sparkplug/UnsToKafkaDemo.java`
- 연계 문서: ADR-0004 (JSON 브리지), ADR-0007 (스키마 레지스트리), `namespace-standard.md` §2
