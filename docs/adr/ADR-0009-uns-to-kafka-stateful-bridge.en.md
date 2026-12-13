# ADR-0009 — Stateful UNS→Kafka governance bridge (English translation)

- Status: **Accepted (PoC)**
- Date: 2026-06-10
- Relations: reuses the ADR-0007 registry as a runtime conformance gate; direct successor of `SparkplugToJsonBridge` (stateful alias resolution, ADR-0004); extends the namespace standard §2 (ISA-95 mapping) across the IT boundary. Code `src/.../kafka/`, demo `UnsToKafkaDemo.java`. *(Original Korean: [ADR-0009-uns-to-kafka-stateful-bridge.md](ADR-0009-uns-to-kafka-stateful-bridge.md))*

## Context

An enterprise UNS has to cross from the OT boundary (Sparkplug/MQTT, report-by-exception, session state machine) into the IT analytics/streaming boundary (Kafka). Sparkplug is stateful (aliases are declared only in NBIRTH; NDATA is alias-only RBE) while Kafka is stateless append-only — a naive bridge cannot resolve aliases and leaks only partial state.

## Decision

1. **A stateful bridge (the backbone).** `UnsStateStore` reconstructs per-edge alias→name mappings plus last-known values. Even though NDATA (RBE) carries only what changed, the last-known store holds the complete current state. Without state there are no correct records.
2. **RBE ↔ Kafka log-compaction isomorphism.** With the message **key = metric identity** (`{device_id}/{metricPath}` for device metrics, `_node/{metricPath}` for node-level metrics), a compacted topic *is* a last-known-value store → an IT consumer reading from the beginning recovers the latest value of every metric. OT state semantics translated into an IT streaming primitive.
3. **Contract validation → DLQ (second governance dimension).** The ADR-0007 registry (`DefinitionStore`) is reused for runtime conformance. Type mismatches / unknown metrics route to a DLQ (the main topic stays clean). Missing-member checks apply at birth only (consistent with RBE).
4. **ISA-95 → topics (third governance dimension).** Namespace standard §2 (`group=Ent:Site:Area`, `edge=Line:Cell`) → Kafka topic `uns.Ent.Site.Area.Line.Cell`.
5. **Carrying the state machine.** NBIRTH establishes state; NDEATH emits STALE tombstones (not drops — consumers see staleness explicitly).

### Revision (2026-12-14): node-level key

- Previously, `TopicMapper.recordKey` used `{device_id}/{metricPath}` for device metrics and `{cell}/{metricPath}` for node-level metrics (the cell is already the last segment of the Kafka topic `uns.{Enterprise}.{Site}.{Area}.{Line}.{Cell}`). Node-level metrics now use the reserved `_node/{metricPath}` key, while device metrics keep `{device_id}/{metricPath}`, matching the `_node` logical identifier the JSON bridge uses in `uns/v1/{group}/{edge}/_node/...`.
- Namespace standard §3 requires globally unique `device_id`s but does not forbid a `device_id` equal to a cell name. Under the old rule, a device named like its cell (e.g. cell `GW3`, device `GW3`) produced the same key `GW3/Rpm` as the node metric in the same compacted topic, so compaction would keep only the later record. This was not observed, but the rule allowed it; `_node` cannot collide because `device_id`s starting with `_` are reserved and never issued (§3).
- `TopicMapper.map` now refuses a `device_id` starting with `_`, matching the JSON bridge, which ignores reserved device IDs from input.
- Across the organization's repositories, only this lab's `UnsToKafkaDemo` and its tests consume the key. Records written with old keys remain in a compacted topic until deleted; because this lab holds only demo data, no key migration is done.

## Honesty (important)

Production UNS→Kafka is typically Confluent + Avro + Schema Registry; this PoC is self-contained with JSON + the file registry of ADR-0007. The compaction demo runs single-node KRaft / single partition. **No seq reordering / out-of-order NDATA handling** (MQTT ordering assumed). At-least-once (exactly-once out of scope). Stated in the demo banner and here.

The Kafka egress is implemented and tested only for node-level messages (`NBIRTH`/`NDATA`/`NDEATH`) in encoding (A). For device messages it maps the topic and key, but `UnsStateStore` keeps alias tables and last values per edge rather than per device: a `DBIRTH` replaces the edge's node state, `NDEATH` tombstones are written under `_node` keys even for device metrics, and a `DDEATH` marks every metric of the edge `STALE` under that device's keys. Metrics without an alias are skipped, and device-level state handling is not implemented. The DLQ is a single uncompacted topic, `uns.dlq`, whose records carry the group and edge in the value; its key is not an identifier because node keys `_node/{metric}` repeat across cells.

## Consequences

- Governance: alias resolution, last-known state, contracts, and the namespace are carried first-class across the IT boundary; violations are quarantined in the DLQ.
- A textbook application of async state-consistency patterns (latest-wins / correlation); the same integration shape as HiveMQ↔Kafka pipelines (e.g. Ignition 8.3 Event Streams).
- Limits: node-level focus (device mapping supported, demo is node-level), single contract mapping, no seq reordering, at-least-once. Producer sends are async fire-and-forget; failures are logged in the async callback (producer retries/idempotence at defaults — delivery guarantee stays at-least-once).

## Links

- Code: [`src/main/java/yggdrasil/sparkplug/kafka/`](../../src/main/java/yggdrasil/sparkplug/kafka/)
- Demo: [`src/main/java/yggdrasil/sparkplug/UnsToKafkaDemo.java`](../../src/main/java/yggdrasil/sparkplug/UnsToKafkaDemo.java)
- Prior: ADR-0007 (registry), ADR-0004 (JSON bridge), [namespace-standard §2](../namespace-standard.en.md)
