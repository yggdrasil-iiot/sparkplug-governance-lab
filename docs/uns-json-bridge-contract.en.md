# UNS JSON bridge output contract (draft v1) (English translation)

> Status: draft v1 (2026-12-13)
>
> Output specification to be published by the governed Sparkplug→JSON bridge in ADR-0004. The first to tenth slices of this contract are implemented in `JsonBridgeCore`. See §10 for what is implemented and what is not yet implemented. *(Original Korean: [uns-json-bridge-contract.md](uns-json-bridge-contract.md))*

## 1. Scope

- Consumer-neutral contract for the JSON namespace. Consumer-specific mappings, such as a particular platform's attribute model, are out of scope.
- The bridge is not a Primary Host (ADR-0001). Complete history belongs to the recording layer. The bridge has no obligation to fill gaps; it only surfaces them.
- Command paths (NCMD, DCMD) are out of scope. The bridge does not publish NCMD or STATE.
- The initial implementation scope is Muninn edges in persistent session mode (`--session`). Muninn repository: [yggdrasil-iiot/muninn](https://github.com/yggdrasil-iiot/muninn).

## 2. Input assumptions (Muninn `--session`)

Assumptions compiled from the Muninn README and source code.

| Item | Fact |
| --- | --- |
| NBIRTH | Contains only three metrics: `governed_definition` (Bytes), `bdSeq` (Int64), and `Node Control/Rebirth` (false). Contains no value metrics. |
| First value location | Carried in DBIRTH when devices exist, otherwise in NDATA. Without `--hierarchy`, NDATA metric names are not declared in any birth. |
| Aliases | Muninn does not use aliases. |
| `seq` | Starts at 0 in NBIRTH, increments by 1 per message, and wraps to 0 after 255. Absent in NDEATH. |
| `bdSeq` | Present only in NBIRTH and NDEATH, not in DATA. With `--session`, the last value is kept on disk in `--session-store`, so after a restart it continues from the next value instead of 0, increasing by 1 per CONNECT and wrapping to 0 after 255. |
| QoS | NBIRTH, DBIRTH, NDATA, and DDATA use QoS 0; only NDEATH uses QoS 1. |
| Definition verification | Muninn compares the SHA-256 of the definition bytes against `manifest.json` in the same directory. This is a source integrity check, not publisher authentication. The definition's `ref` and `version` are not in NBIRTH; the bridge reads them from configuration only. |
| Sample metadata | Each sample metric always carries `Quality` (Int32: 192/0/500) and `ua_statuscode` (UInt32) properties. `ua_server_timestamp` and metric `timestamp` (source time) are omitted when absent and are not filled with transmit time. |
| Rebirth | On receiving an NCMD Rebirth, Muninn re-verifies the definition and republishes. If verification fails, it sends NDEATH and exits. Muninn does not initiate rebirth on its own. |
| Publishing mode | Muninn publishes all members every cycle rather than using report-by-exception. |

## 3. Input profiles

- Input profiles are fixed per edge in bridge configuration rather than inferred from input. Inferring the profile would allow a publisher to downgrade its profile by omitting `governed_definition`.
- `governed`: for registered Muninn edges. To publish normal values, an allowed digest set (§6) must be configured; with an empty set, the result is `UNCONFIGURED` and the edge is blocked. Samples with missing or malformed `Quality` or `ua_statuscode` are rejected. Exception: a missing reading that carries neither property is published as missing.
- `generic`: for all other publishers. Missing fields are omitted. In neither profile does the bridge fabricate `Quality` 192.
- `governed_definition` in NBIRTH is compared with the configured digests. When it is `VERIFIED`, its `members` also define the names and types that DATA may carry without a birth declaring them.
- Binding publishers to topics is the broker ACL's responsibility. Until ACLs are enforced, profile configuration alone does not authenticate publishers.
- The configured profile is exposed in `_status.profile`.

## 4. Topics and value messages

- The topic is `uns/v1/{group}/{edge}/{device}/{metricPath}`.
- The device level is always present. Under the rule before the first slice, `uns/{group}/{edge}/{metricPath}`, identical metrics from two devices overwrite each other. Node-level metrics use `_node` in the device slot. Device IDs starting with `_` (`_node`, `_status`, etc.) are reserved.
- `v1` is included in the path because payload versioning alone cannot signal topic structure changes, and changing the structure breaks existing `uns/` subscriptions.
- `:` inside identifiers is preserved as-is (namespace standard §2).
- Value messages are published as 1 retained message per topic with QoS 1.

```json
{"v":1,"value":42.5,"datatype":"Double","sourceTime":1765600000123,"serverTime":1765600000125,"quality":192,"uaStatusCode":0,"state":"LIVE","generation":"E1@1765600000000","seq":17,"definitionSha256":"9f2c…"}
```

| Field | Required | Rules |
| --- | --- | --- |
| `v` | Yes | Major version of the JSON contract. Adding fields is backward-compatible, and consumers ignore unknown fields. Independent of UDT SemVer. |
| `value` | Yes | Follows the value encoding rules below. |
| `missing_reason` | No | Raw string from the Q-wire v1 `missing_reason` property, present only with `"value": null` and omitted when the input has none, using the contract's spelling instead of camelCase. |
| `datatype` | Yes | Sparkplug `MetricDataType` name. |
| `sourceTime` | No | Metric `timestamp`. Omitted when absent; not filled with transmit time or bridge receive time. |
| `serverTime` | No | Property `ua_server_timestamp`. Omitted when absent. |
| `quality` | `governed`: Yes / `generic`: No | Raw `Quality`. Not altered by the bridge. Absent for a missing reading without a status. |
| `uaStatusCode` | `governed`: Yes / `generic`: No | Raw `ua_statuscode` (UInt32). Absent for a missing reading without a status. |
| `state` | Yes | `LIVE` or `STALE`. Session state observed by the bridge, independent of the source `quality`. |
| `staleReason` | When `STALE` | One of `NDEATH`, `DDEATH`, `SEQ_GAP`, `DIGEST_MISMATCH`, `MISSING_METADATA`, `BRIDGE_RESTART`, `NOT_IN_BIRTH`. `BRIDGE_RESTART` also marks values of an earlier generation and values whose session is not certain (§10.10). |
| `generation` | Yes | Identifier assigned by the bridge to an accepted NBIRTH. Formed by combining the edge and the NBIRTH payload timestamp. If the NBIRTH has no payload time, the bridge uses a number of its own instead (`{edge}@untimed-{n}`). `bdSeq` restarts from 0 and therefore cannot distinguish sessions. Consumers use this value to correlate value messages with `_status`. It does not guarantee distinguishing inputs on its own (§5 limitations). |
| `seq` | No | `seq` of the DATA message or live birth that carries the value. Absent on `STALE` republishes. |
| `definitionSha256` | `governed`: Yes | Hexadecimal SHA-256 of the NBIRTH `governed_definition` bytes for the generation this value belongs to. |

Value encoding rules:
- Int64/UInt64 values exceeding 2^53 are published as strings, with the type distinguished by `datatype`.
- NaN and ±Infinity are published as the strings `"NaN"`, `"Infinity"`, and `"-Infinity"`.
- Full JSON escaping is applied to strings.
- Sparkplug `is_null` is published as `"value": null`.
- Explicit missing readings follow Muninn's Q-wire v1 contract (byte copy at `docs/contracts/upstream/q-wire.md`, pinned in `pins.json`). When a metric carries the String property `missing_reason`, the bridge publishes it with `"value": null` and writes `missing_reason` right after `value`, keeping the raw string even when the reason is not in the contract's table; it never writes a normal value for such a metric. If `missing_reason` arrives on a metric that also carries a value (W2 allows it only with `is_null`), the bridge drops the value and publishes the metric as missing (fail closed; this is the bridge's own choice). An `is_null` metric without the property is published as before, without `missing_reason`. The field name follows the contract's spelling, not the camelCase of the other fields.
- Bytes metric values are not published in v1.
- `is_historical` values must not overwrite the retained current value and are not published in v1.
- Joining (tightening) results, defined in Muninn's draft contract Q-wire event v2 (the bridge keeps a byte copy in `docs/contracts/upstream/q-wire-event-v2.md`), are events, not current values. For a device whose DBIRTH (live or certificate) or DATA carries the `record_kind` property, the bridge publishes nothing: neither a value topic nor the quarantine topic. This holds until the device's next DBIRTH without `record_kind` or a new NBIRTH. When DATA or a live DBIRTH arrives from such a device, values the bridge published earlier for it are republished as STALE (`NOT_IN_BIRTH`) and cleared after `vanishMillis` (§10.4). Its messages still take their place in the `seq` check, and the bridge does not count them or judge whether they are well formed. A DDATA of a device not yet known as such is first checked against W22, also when it carries `record_kind` (§10.9), and a message that breaks W22 does not change this state.
- `_types_/`, `Node Control/`, `bdSeq`, and `governed_definition` metrics are not published to value topics.

## 5. Session rules

The eleventh slice changed some of the rules in this section; where they differ, §10.10 applies.

The status topic is `uns/v1/{group}/{edge}/_status/state`, published as retained with QoS 1.

```json
{"v":1,"profile":"governed","online":true,"ready":true,"generation":"E1@1765600000000","bdSeq":0,"definition":{"observedSha256":"9f2c…","allowed":["9f2c…","41ab…"],"result":"VERIFIED","ref":"line1-mixer","version":"2.27.0"},"counters":{"seqGaps":0,"rejectedSamples":0,"notInBirth":0,"dataWithoutBirth":0,"malformedMessages":0}}
```

`online` is the Sparkplug connection state, and `ready` indicates whether the data can be trusted. `ref` and `version` come from configuration. While an edge is waiting for its certificate NBIRTH, `_status` also carries a `recovery` object with `since` (bridge clock time in epoch milliseconds when the wait began) and `overdue` (boolean). A `_status` without `recovery` means that no wait for the recovery alarm is running. An offline edge has no `recovery` even while the bridge would accept its certificate.

The bridge status topic is `uns/v1/_bridge/{bridgeId}` (retained), with `{"v":1,"online":false}` set as the MQTT Will. Because retained `LIVE` values remain if the bridge terminates abnormally, consumers do not trust any `state` published by that bridge while this value is `false`.

| Event | Bridge behavior |
| --- | --- |
| NBIRTH | Opens a new `generation`. Clears this edge's name and alias cache (alias key: group, edge, device or `_node`, alias). Sets the next expected `seq` to the `seq` of the NBIRTH + 1. Computes and judges the digest (§6). Updates `_status`. LIVE values of the earlier generation become `STALE` (`BRIDGE_RESTART`). Muninn's NBIRTH carries no values; values in the NBIRTH of a `generic` publisher are published. A late NBIRTH of a session that is already known or has ended does not open a new generation. |
| DBIRTH | Registers this device's names and types in the cache and publishes values as `LIVE` when they are known to belong to the current session (§10.10). |
| DATA with expected `seq` | Validates name, type, and metadata, then publishes as `LIVE` when the message is known to belong to the current session and no later message of the same device is waiting (§10.10). |
| DATA with a name not in any birth | In `governed`, checks against the definition members in the allowed digest set; if absent, rejects it and increments `notInBirth`. In `generic`, publishes it. |
| Missing or malformed `Quality`/`ua_statuscode` in a `governed` sample | The bridge rejects the sample, increments `rejectedSamples`, and, if the topic's last value was `LIVE`, republishes the previous value as `STALE` (`MISSING_METADATA`). Exception: a Q-wire v1 missing reading carrying neither `Quality` nor `ua_statuscode` is not rejected (per W3, it carries them only when a status was received) and is published as missing (`"value": null` with `missing_reason`) so the previous value is no longer used (W5), whereas a missing reading with malformed `Quality` or `ua_statuscode` is still rejected. |
| DDATA that breaks W22 of Q-wire v2 | The bridge publishes no value of the message and increments `malformedMessages`. Values already published stay as they are, and the `seq` counts (§10.9). |
| Duplicate or out-of-order `seq` within a short reorder window | Compares messages with the same `seq` by session and content, drops duplicates, reorders within the window, and handles 255→0 wraparound. |
| Forward `seq` gap remaining after the window | Marks affected values `STALE` (`SEQ_GAP`) and increments `seqGaps`. Within the same known generation, a metric returns to `LIVE` with a later sample that passes the name, type, and metadata checks. With certificates, a device whose DDATA carries only aliases waits until its names are confirmed (§10.10). Muninn sends all members every period, so it recovers in the next periods. |
| `seq` 0 or suspected reset (possible missed birth) | The generation is uncertain. Marks the edge `STALE` and resubscribes to `$sparkplug/certificates/#` to receive retained NBIRTH/DBIRTH. Opens a new generation if the digest is in the allowed digest set; otherwise follows §6. Escalates alerting if not recovered within a set time. |
| NDEATH matching the current generation's `bdSeq` | Sets `_status.online=false` and `ready=false`. Does not delete this edge's values; republishes the last values as-is with `STALE` (`NDEATH`) (same approach as the STALE tombstone in Kafka egress, namespace standard §2.2). Rejects DATA until the next NBIRTH. Rejected DATA is counted in `dataWithoutBirth` (§10.7). |
| NDEATH with a different `bdSeq` | An NDEATH with a different `bdSeq` is treated as a late Will of an earlier generation and ignored. Exception: while the edge waits for its certificate, it is held as described in §10.2. A restarted process may happen to reuse `bdSeq` 0 (limitation). |
| DDEATH | Marks only that device `STALE` (`DDEATH`) and rejects DDATA until a new DBIRTH. Muninn does not send DDEATH; this rule is for `generic` publishers. Rejected DATA is counted in `dataWithoutBirth` (§10.7). |
| Metric or device missing from a new birth | Marks the topic `STALE` and clears it with an empty retained message after a set time. |
| Bridge restart | 1) First subscribes to `uns/v1/{group}/#` published by the bridge to discover existing retained topics. 2) Republishes those topics as `STALE` (`BRIDGE_RESTART`). 3) Receives NBIRTH/DBIRTH from `$sparkplug/certificates/#`. 4) Anchors the `seq` baseline on the first live DATA rather than 0 from the certificate. |
| Broker disconnect | As soon as the input connection is lost, all LIVE values move to `STALE` (`BRIDGE_RESTART`) and `online` becomes unconfirmed. After reconnect, it is handled like a bridge restart. |

Using Aware certificates (measured 2026-12-13, ADR-0002, follow-up of 2026-12-13):
- Certificates are the original birth payloads and persist after NDEATH. Only generation metadata is obtained from certificate births. Values stay `STALE` until new DATA arrives, and `online` stays undetermined until a live message arrives.
- A new NBIRTH does not clear DBIRTH certificates of an earlier session. A DBIRTH certificate whose payload time is earlier than that of the NBIRTH certificate of the same edge is dropped. Exception: one that is at most 5 ms earlier and has a `seq` from 1 to 5 may belong to the new session, so the bridge requests it again. An equal time is valid (measured: the same millisecond). Both times come from the edge's clock, so no clock synchronization is needed. The edge must fill in the payload time; Muninn does.
- Certificates carry message expiry `sparkplug.systopic.msgExpiry` (default 4294967296 seconds). Expiry counts from the birth and is not renewed by data, so even a connected edge's certificates disappear after that time (measured in ADR-0002 §3.3). If an operator lowers this value and a certificate expires, the bridge keeps the edge `STALE` until the next live birth arrives.

The bridge does not publish NCMD or STATE. It is not a Primary Host, and because Muninn terminates its feed if rebirth re-verification fails, a non-Primary bridge must not risk stopping the feed.

Limitations:
- If a birth is lost and `seq` happens to match the expected value, the bridge also compares times and certificates (§10.10). If these do not differ either, it cannot detect the change of generation.
- Because input QoS is 0, output QoS 1 is not an end-to-end guarantee.
- Tahu's `MetricBuilder` stamps the build time as the metric timestamp unless the publisher sets `.timestamp(null)`, and the decoder returns `null` only when the wire carries no timestamp. Muninn sets `.timestamp(null)` when the OPC UA source time is absent. A publisher that keeps the default sends its build time as `sourceTime`, and the bridge cannot tell the difference.

## 6. Definition digest evaluation

- The bridge always computes the SHA-256 of the NBIRTH `governed_definition` bytes.
- In the `governed` profile, configuration specifies a per-edge allowed digest set. The set contains the current definition, and includes the next definition only during rollout windows. This set is generated from the same source that Muninn verifies (`recipe/<ref>/<version>/` and `manifest.json`). Re-verification against a mounted registry is optional.
- There are four evaluation results:
  - `VERIFIED`: in the allowed set.
  - `MISMATCH`: outside the allowed set.
  - `MISSING`: no definition in NBIRTH.
  - `UNCONFIGURED`: no allowed set is configured (a configuration error in `governed`, and blocked).
- In `governed`, any result other than `VERIFIED` blocks new values for that generation. Values from the previously accepted generation are republished as `STALE` (`DIGEST_MISMATCH`), preserving their original `definitionSha256`. The observed digest, allowed set, and evaluation result are recorded in `_status.definition`. Optionally, blocked values may be routed to a non-retained quarantine topic `uns/v1/_quarantine/{group}/{edge}/…` (quarantine rather than deletion, as with the ADR-0009 DLQ).
- In `generic`, values are not blocked; only the evaluation result is recorded.
- Original `spBv1.0` messages and the recording layer are untouched. Blocking a derived copy does not conflict with the "never drop OT data" (ADR-0012) principle. DriftMonitor (ADR-0012) is for observation; this evaluation decides whether bridge output conforms.
- A digest match is a source integrity check, not publisher authentication.

## 7. Delivery

- Value messages, `_status`, and bridge status are all published as retained with QoS 1. If a retained message is lost, an incorrect last value remains.
- On state transitions, `_status` is published first and value messages second. Because the two are not delivered atomically, consumers compare each value's `generation` against `_status.generation`.
- The bridge does not guarantee history. Any history built from this output is not authoritative.

## 8. Verification scenarios

The list below consists of gate candidates. §10 lists the scenarios the first slice covers. The setup is Muninn or a synthetic Tahu publisher → HiveMQ CE with Sparkplug Aware Extension → bridge → JSON observer. Because running two Muninn instances on the same edge causes a client ID collision, a synthetic publisher is required to test device collisions, `seq` injection, and `generic` input.

| # | Scenario | Input | Expected |
| --- | --- | --- | --- |
| 1 | Two devices using the same metric name | Synthetic | Published to distinct topics |
| 2 | Uncertain (192 + Uncertain code) | Muninn + simulated status | `quality` 192, original `uaStatusCode` |
| 3 | `Uncertain_LastUsableValue` | Same as above | `quality` 500 |
| 4 | Missing source timestamp | Synthetic | `sourceTime` omitted, not filled with bridge time |
| 5 | NDEATH | Muninn | All values `STALE` (`NDEATH`), `online=false` |
| 6 | DATA after NDEATH and before next NBIRTH | Synthetic | Rejected |
| 7 | Forward `seq` gap | Synthetic | `STALE` (`SEQ_GAP`), per-metric return to `LIVE` on next cycle |
| 8 | Duplicate, out-of-order `seq`, 255→0 | Synthetic | Duplicates dropped, wraparound handled |
| 9 | `seq` 0 reappears (missed birth) | Synthetic | Edge `STALE`, recovered from certificate |
| 10 | Bridge restart | Muninn | Existing retained values `STALE` (`BRIDGE_RESTART`), DBIRTH recovered from certificate, `seq` baseline set on first DATA |
| 11 | Bridge restart after a new session sends only NBIRTH without DBIRTH | Synthetic | Previous DBIRTH certificate discarded by timestamp |
| 12 | Bridge restart after NDEATH | Synthetic | Certificate present, `online` undetermined, values `STALE` |
| 13 | Forced bridge kill | Muninn | `_bridge` Will `online:false` |
| 14 | `bdSeq` 0 repeated after restart | Synthetic edge that repeats 0 (`JsonBridgeRecoveryTest`) | Distinguished by new `generation` |
| 15 | Digest outside the allowed set | Normal Muninn, only bridge set changed | New values blocked, previous values `STALE` (`DIGEST_MISMATCH`) |
| 16 | Rollout (set contains current + next) | Muninn definition change + rebirth | New generation `VERIFIED` with no gap |
| 17 | `governed` sample without `Quality` | Synthetic | Rejected, `MISSING_METADATA` |
| 18 | `generic` publisher | Synthetic | Missing fields omitted, no fabricated 192 |
| 19 | Metric missing from a new birth | Synthetic | Marked `STALE` then deleted |
| 20 | DDEATH | Synthetic | Only that device `STALE` |
| 21 | Int64 boundary values, NaN, special strings | Synthetic | Matches §4 rules |

The broker certificate behavior in scenarios 10–12 has already been measured (ADR-0002, follow-up of 2026-12-13). These scenarios verify bridge behavior.

## 9. Open decisions

Decided (2026-12-14):
- **Kafka egress node-level key**: Node-level metrics now use the reserved `_node/{metricPath}` key instead of `{cell}/{metricPath}`, while device metrics keep `{device_id}/{metricPath}`. Namespace standard §3 does not forbid a `device_id` equal to a cell name but never issues `device_id`s starting with `_`, so this removes the collision risk and matches the JSON bridge (`uns/v1/{group}/{edge}/_node/...`). `TopicMapper.map` now refuses `device_id`s starting with `_`, and no key migration is done because only this lab's `UnsToKafkaDemo` and its tests consume the key on demo data.
- **Legacy `uns/{group}/{edge}/{metricPath}` path**: Not kept alongside `uns/v1/...`. No code has published it since the first slice of the bridge (the switch is recorded in ADR-0004 §4.1), no repository in the organization subscribes to it, and ADR-0004 §2 keeps it only as the record of the 2026-06 experiment. The namespace standard's read ACL on `uns/#` also covers `uns/v1/...`.
- **Hierarchy encoding (B) in Kafka egress**: Decided 2026-12-14: the Kafka egress supports only hierarchy encoding (A) from namespace standard §2.1 and node-level messages; encoding (B) and Muninn feeds are out of scope. No consumer needs (B) on Kafka; the only Kafka consumer is this lab's `UnsToKafkaDemo` and its tests. Accepting (B) topics in `TopicMapper.map` would not be enough, because the Kafka path skips metrics without aliases (Muninn sends none), keeps state per edge rather than per device, and lacks a `governed_definition` check, so a direct (B) path would repeat work the JSON bridge already does and bypass its `VERIFIED` gate. If a consumer later needs Muninn data on Kafka, the choice will be made from three facts: which consumer needs it, whether it needs ISA-95 shaped Kafka topic names, and whether it needs only the governed latest state or also rejected records and transitions.

Open:
- None.

## 10. Implementation status

The first slice of this contract is now implemented in the pure core `JsonBridgeCore` (package `yggdrasil.sparkplug.uns`, with `JsonValues` for value representation). `SparkplugToJsonBridge` only wires MQTT: it decodes each message, passes it to the core, and publishes the returned messages. Its publish client sets a retained Will `{"v":1,"online":false}` on `uns/v1/_bridge/{bridgeId}`, publishes `{"v":1,"online":true}` on connect, and publishes `online:false` on a graceful close.

**Implemented**
- `uns/v1/{group}/{edge}/{device|_node}/{metricPath}` topics
- Value messages with the §4 fields and value representation rules
- `_status` published before values
- A `generation` per NBIRTH
- NDEATH and DDEATH republishing values as STALE with the last value and no `seq`
- Rejecting DATA without an accepted birth (before any NBIRTH, after NDEATH, and for a device after DDEATH until its DBIRTH)
- Ignoring an NDEATH whose `bdSeq` differs from the current NBIRTH
- Not publishing control and definition metrics, `is_historical` values, Bytes/structured types, and names containing `+` or `#`
- Reporting the SHA-256 of `governed_definition`

**Not implemented yet**
- None. The optional quarantine topic and re-verification against a mounted registry are implemented in §10.6.

**Deviation**
- When an NBIRTH carries no payload timestamp, the generation becomes `{edge}@untimed-{n}` with a bridge-local counter.

Unit tests `JsonBridgeCoreTest` and `JsonValuesTest` (21 tests) send every payload through the Tahu encoder and decoder, covering §8 scenarios 1, 4, 5, 6, 14, 20, and 21. Scenario 13 is covered by a unit test of the status topic and payload and was also checked on a live HiveMQ CE broker: after a graceful close and after a killed process, a new subscriber receives a retained `{"v":1,"online":false}`. Synthetic unit tests cover the full field set for scenarios 2 and 18 (metadata passed through unchanged; missing fields omitted). For scenario 2 only, the Muninn gate also checks with real Muninn input that an Uncertain `Rpm` keeps quality `192` and `uaStatusCode` `0x40000000`; scenario 18 remains synthetic only. Scenarios 7 and 8 are covered in §10.1, scenarios 9 to 12 in §10.2, scenarios 15 to 18 in §10.3, and scenario 19 in §10.4. Scenarios 2, 3, 5, 10, 13, 14, 15, 16, and 19 were also checked with real Muninn input by the gate `scripts/run-json-bridge-muninn-gate.sh` on both the node path (NDATA) and, with `--device`, the device path (DBIRTH/DDATA) (2026-12-13). The procedure and run record are in `docs/reproduce/json-bridge-muninn.md`. Scenarios 1, 6, 18, and 20 stay covered by the synthetic publisher in unit tests because Muninn cannot produce their inputs with or without `--hierarchy`. Scenario 1 requires two devices on one edge, whereas one Muninn process publishes one device and two processes on one edge clash on the client ID; scenario 6 requires DATA after NDEATH and before the next NBIRTH, whereas Muninn publishes NDEATH and disconnects. Scenario 18 requires samples without `Quality`, whereas Muninn always attaches `Quality` and `ua_statuscode`; scenario 20 requires DDEATH, which Muninn never sends.

### 10.1 `seq` ordering (second slice)

The eleventh slice changed some of the rules in this section; where they differ, §10.10 applies.

The second slice adds per-edge `seq` ordering to `JsonBridgeCore`.

- Ordering applies per edge to messages that carry `seq`: DBIRTH, NDATA, DDATA, and DDEATH. NBIRTH sets the next expected `seq` to its own `seq` + 1 (1 for a compliant edge) and empties the reorder window. NDEATH carries no `seq`.
- `seq` runs from 0..255 and wraps. The distance from the expected `seq`, modulo 256, determines how each message is handled:
  - 0: the next expected message; it is applied, followed by any waiting messages that now follow in order.
  - 1..127: ahead of expected; the message waits in the reorder window. If the same `seq` arrives again, the bridge compares the sessions and content of the two (§10.10).
  - 128..255: a duplicate or a message that arrived after its gap was already declared; its values are dropped. A late DBIRTH or DDEATH of the current session can still be applied (§10.10).
- When a gap is declared, `counters.seqGaps` in `_status` is incremented by 1 and `_status` is published first. Because the contents of the missing messages are unknown, every LIVE value of the edge is republished as STALE (`SEQ_GAP`). Values already STALE keep their earlier reason (a `SEQ_GAP` does not hide a `DDEATH`). The expected `seq` then moves to the nearest waiting message, and waiting messages are applied in order. A metric carried by a waiting message therefore shows STALE and then LIVE again in the same step; later samples bring each metric back to LIVE.
- A DATA message for a dead device (after DDEATH) is rejected, but still uses up its `seq` so it does not cause a gap.
- An accepted NDEATH discards all messages still waiting in the reorder window, because they belong to the session that ended.
- A message without `seq` cannot be ordered and is applied as it arrives.

The reorder window thresholds are a bridge choice rather than values taken from the Sparkplug specification. By default, a gap is declared when more than 16 messages wait behind it, or when the oldest waiting message has waited 500 ms. Both limits are set in `JsonBridgeCore.Settings` (`windowMessages`, `windowMillis`) and from the command line with `--window-messages=<n>` and `--window-millis=<n>` (§10.8). The message limit must be in 1..127 so that it stays inside the half range, and `windowMillis` must be positive. `SparkplugToJsonBridge` calls `JsonBridgeCore.tick()` on a timer every `windowMillis / 5` (at least 10 ms; 100 ms with the default), so a gap is declared even when the edge goes quiet.

A `seq` reset without a birth (scenario 9) is covered in §10.2.

`JsonBridgeSeqTest` adds 12 tests using a manual clock, bringing the total with the earlier tests to 33. They cover scenario 7 (a gap declared after the window time and after the message limit, followed by recovery on the next sample) and scenario 8 (duplicate dropped, reordering inside the window, and 255 to 0 wrap). In a mutation check, switching ordering off in the core causes 6 of the new tests to fail, and removing the rule that keeps an earlier `DDEATH` reason causes 1 to fail. In a live check on a temporary HiveMQ CE broker, a synthetic edge sent NBIRTH, NDATA `seq` 1, and NDATA `seq` 3, then stayed silent; about 500 ms later the bridge published `_status` with `seqGaps` 1, both values as STALE (`SEQ_GAP`), and then the `seq` 3 value of `Rpm` as LIVE.

### 10.2 Certificate recovery (third slice)

The eleventh slice changed some of the rules in this section; where they differ, §10.10 applies.

The third slice adds recovery from aware certificates to `JsonBridgeCore` and `SparkplugToJsonBridge`. It covers a `seq` reset without a birth (scenario 9), bridge restart (scenario 10), an earlier session's DBIRTH certificate (scenario 11), restart after NDEATH (scenario 12), and broker reconnect.

**Reset suspicion**
- A `seq` that no reorder window explains is treated as a possible reset with a lost NBIRTH: either the message is more than the window message limit (16) behind the expected `seq`, or its `seq` is 0 or 1 and it is more than 16 ahead.
- Messages behind by 16 or less are still dropped as duplicates, so the 255 to 0 wrap and reordering inside the window behave as before.
- On a suspected reset, `counters.seqGaps` increments by 1, `_status` is published first with `ready` false (`online` stays true because live traffic is arriving), every LIVE value of the edge becomes STALE (`SEQ_GAP`) while values already STALE keep their reason, waiting messages are discarded, and DATA of the edge is dropped until a certificate arrives.
- The core asks the wrapper to subscribe again to `$sparkplug/certificates/spBv1.0/{group}/NBIRTH/{edge}` and `.../DBIRTH/{edge}/+`, causing the broker to resend the retained certificates.
- The contract's escalation when recovery takes too long is now implemented in `JsonBridgeCore` (§10.5). If no certificate NBIRTH arrives within `recoveryMillis` (default 30 s), `_status` is republished once with `recovery.overdue` set to `true`. The overdue alarm itself does not cause a new certificate request, and values stay STALE with their earlier reason.

**Certificate rules**
- The certificate NBIRTH decides the generation. If it equals the generation the bridge already recorded (edge plus NBIRTH payload timestamp), that generation stays. If it differs, a new generation opens with the certificate's `bdSeq` and definition digest, and the aliases and dead-device records of the earlier session are cleared. In both cases, values stay STALE and `ready` stays false until live DATA arrives. The expected `seq` is set from live messages, not from the certificate: from the first live DATA, or from the number after the last live message of this session already seen during the wait.
- Certificates open a session only while an edge is recovering (bridge start, reconnect, suspected reset). After a live NBIRTH, they are used only to judge sessions and confirm names (§10.10). After the first live message of a session recovered from a certificate, a DBIRTH certificate and the NBIRTH certificate of a newer session are still accepted. "Broker reconnect" below explains this.
- DBIRTH certificates wait until the edge's certificate NBIRTH is known. A DBIRTH certificate whose payload timestamp is strictly earlier than the certificate NBIRTH's is discarded and that device's DDATA is rejected until a live DBIRTH; an equal timestamp is valid. A valid DBIRTH certificate registers the device's metric aliases without publishing values. If either timestamp is missing, the DBIRTH certificate is accepted.
- When only certificates have been seen since the bridge connected or reconnected, `_status` carries `online` as JSON `null` and `ready` as false (a certificate survives NDEATH, so it does not prove the edge is online). The first live message sets both `online` and `ready` to true.

**Bridge restart**
- Restart follows the order of §5: the wrapper subscribes to `uns/v1/{group}/#`, collects retained messages until none has arrived for 300 ms (at most 3 s), and then unsubscribes.
- `JsonBridgeCore.restore` republishes, per edge, `_status` first (`online` `null`, `ready` false, with generation, `bdSeq`, definition digest, and `seqGaps` counter carried over) and then the LIVE values as STALE (`BRIDGE_RESTART`) without `seq`. Values already STALE keep their reason.
- Only after this does the bridge publish `online:true` on `uns/v1/_bridge/{bridgeId}`, then subscribe to `$sparkplug/certificates/spBv1.0/{group}/#` before `spBv1.0/{group}/#`.

**Broker reconnect**
- The bridge manages both MQTT connections itself (`MqttLink`). It does not use Paho 1.2.5's automatic reconnect. Its retry delay is shared by all clients in the process, and it does not notice a broker that stops answering while the connection stays open.
- A lost connection reopens every second (`RETRY_MILLIS`), each time with a new client. The bridge waits at most 10 s (`WAIT_SECONDS`) for a CONNACK, SUBACK, or PUBACK. Without an answer, it gives up the connection and opens another. A message without a PUBACK is sent again on the new connection, so a consumer can receive it twice.
- **Lost connection**: When an open input connection is lost, the values go STALE and the statuses are published once. A failed connection attempt publishes nothing, so messages waiting for the publish connection do not grow while the broker is away.
- When the subscribing client loses its connection, `JsonBridgeCore.disconnected` marks values STALE at once, and messages waiting in the reorder window are no longer published. The recovery wait (§10.5) starts again on reconnect.
- If the subscribing connection drops at startup while retained output is read, what was read is discarded and read again. Startup fails after 5 attempts. `online:true` is not published until the retained output is read completely and republished as STALE.
- If the broker refuses the live topics after a reconnect, the bridge requests them again every second. At startup, a refusal lasting 5 attempts ends startup with an error. If only the certificate filter is refused, the bridge logs it and continues. A certificate request after a suspected `seq` reset repeats every second until the broker grants it.
- A certificate NBIRTH whose payload time is earlier than the known generation's NBIRTH is not applied at once. It can belong to an earlier session, which a broker can return if it loses its newest retained message. It can also belong to a new session of an edge whose clock is set back while the bridge misses the live NBIRTH, such as an edge without a battery-backed clock that starts in 1970. The bridge follows it in three cases: (1) it arrives after the known generation's certificate, because messages on one topic keep their order; (2) live messages with a time between the two NBIRTHs keep arriving for 5 seconds; or (3) the known generation's certificate does not arrive within `recoveryMillis` and live messages arrive. Until then, values stay STALE. In case (1), a live message not older than the known NBIRTH can belong to either session, so it is not published for up to 5 seconds.
- The bridge remembers the last 32 generations it has seen live and left. It ignores a certificate NBIRTH for any of those generations, regardless of time. The only exceptions are when it arrives after the known generation's certificate, or when the known generation is itself known only from a certificate and is newer. If no certificate is followed, the values stay STALE and the recovery alarm (§10.5) reports the wait. For an edge last known offline, no alarm is raised, and its DATA is counted in `dataWithoutBirth` (§10.7). A live NBIRTH is always accepted.
- When the bridge follows a session whose clock is set back, it drops the names and aliases of all devices on that edge and requests the certificates again. It does so because time no longer shows which session a DBIRTH belongs to. A device's values return with its certificate or its next live DBIRTH. In such a session, the last DBIRTH certificate to arrive for a device counts. If the certificates requested the first time include the NBIRTH of the generation the bridge just left, the bridge returns to that generation. After that, the order in which the certificates arrive decides.
- When the subscribing client reconnects, `JsonBridgeCore.reconnected` handles it like a restart from in-memory state (LIVE values become STALE `BRIDGE_RESTART`, `online` is unconfirmed, and recovery waits for the certificate NBIRTH), and the wrapper subscribes again.
- After a reconnect, an edge's DATA is rejected until its certificate or live NBIRTH arrives, because the edge may have restarted with another definition while the bridge was disconnected. If the broker keeps no certificates, values therefore stay STALE until the next live NBIRTH, and the recovery alarm (§10.5) reports the wait.
- A live DBIRTH or DDEATH arriving during this wait, or the wait after a bridge restart or suspected `seq` reset, is held. It is applied when the certificate NBIRTH arrives unless older than that NBIRTH. Any DBIRTH certificate not newer than the held message is ignored.
- A live DBIRTH without a time that arrives during the wait is not held, because its session is unknown. It also ends the names of a DBIRTH held before it for that device, and DBIRTH certificates of that device are ignored until its next live DBIRTH.
- Aliases known before a reconnect or a suspected `seq` reset are no longer used. Node aliases are set again by a live NBIRTH or an NBIRTH certificate, and device aliases by the device's next DBIRTH or DBIRTH certificate. Until then, metrics that carry only an alias are not published. When a DBIRTH certificate changes the names of a device that already has LIVE values, those values become STALE. If the bridge applied a device's DDEATH before the reconnect, the device stays dead within the same generation until a live DBIRTH or a certificate newer than that DDEATH arrives. In another generation, that DDEATH does not count.
- The broker can send a DBIRTH certificate before device messages that were sent earlier. The certificate is therefore held and applied when the first DATA of that device sent after the DBIRTH arrives. Earlier DATA is read with the names known before. A DBIRTH certificate that is not newer than the device's live DBIRTH or DDEATH is ignored.
- A device's certificates arrive in the order they were created. Therefore, among a device's DBIRTH certificates, the last one to arrive counts regardless of its time. If a certificate arrives after one with a later time, the edge's clock was set back or the broker reordered delivery. Because the broker keeps the newest certificate, the bridge requests the certificates once more. Until the certificate for the device's live DBIRTH arrives, the bridge ignores all other DBIRTH certificates for that device. When it arrives, the certificates that arrived before it are dropped. A certificate already present when the live DBIRTH arrives is dropped if it is not later in both time and `seq`. DATA that is later than a DBIRTH certificate in `seq` but earlier in time does not use the certificate's names when the device's names are already known. When those names are unknown, the certificate's names are used until the right certificate or a live DBIRTH arrives.
- The broker can also send the certificate of an earlier session first and the current one after live messages arrive. The bridge then opens the newer generation, marks values STALE, and keeps the device births and deaths sent after that NBIRTH. Live messages sent before the certificate NBIRTH are not published under its generation. Values that arrive between the two certificates carry the earlier generation; the bridge cannot detect this until the newer certificate arrives (limitation).
- When a certificate NBIRTH opens a newer generation, live messages older than that NBIRTH belong to the prior session and are not applied. If one arrives after values become LIVE again, they turn STALE (`BRIDGE_RESTART`) until a message from the current session arrives. If only such older messages arrive for 5 seconds, the edge's clock is set back; the bridge follows them again and takes a new `seq` baseline. The last DBIRTH or DDEATH of each device that arrived in those 5 seconds then sets the device's names or ends the device, but its values are not published.
- While an edge waits for its certificate, an NDEATH with the known session's `bdSeq` marks the edge offline, but a certificate NBIRTH of another generation is still accepted. NDEATHs with other `bdSeq` values are all held. When the certificate NBIRTH arrives, the one with its `bdSeq` is applied and the rest are dropped. Because a restarted edge can repeat its `bdSeq`, another reconnect drops the held ones.
- If live messages from this session arrived during the wait, the expected `seq` is the number after the last one. Otherwise, the first live message sets it. If a DBIRTH or DDEATH was sent before that first message but arrives after it, it still changes the device's names or ends the device. The values of such a DBIRTH are not published. If its names differ, the device's LIVE values become STALE (`BRIDGE_RESTART`) because they were read with the old names. Until that DBIRTH arrives, they are LIVE under the old names (limit).
- Limit: if an edge's clock goes back by only milliseconds and messages or certificates of the old and new sessions cross within that time, the bridge cannot always tell them apart. A value can then be published under a name of the old session until the device's next DBIRTH.
- Output the publishing client cannot send yet waits in an ordered backlog and is sent after it reconnects. When a value becomes STALE, unsent LIVE messages of the same topic are removed from the backlog; otherwise a value known not to be current would go out LIVE later. `online:true` on the bridge topic is published only after the backlog is empty. Until then, consumers must not treat the values as current.

**Bridge choices and limits**
- The reset suspicion rule (more than 16 behind the expected `seq`, or `seq` 0 or 1 and more than 16 ahead) is a bridge choice.
- Representing unconfirmed `online` as JSON `null` is a bridge choice; the contract only says "unconfirmed".
- Keeping the existing reason on values already STALE during restart (the same rule as for `SEQ_GAP`) is a bridge choice; the contract text says all topics.
- A restarted stream that stays within 16 behind the expected `seq` can look like duplicates. The bridge drops such messages until several in a row are behind or a certificate shows the next session (§10.10).
- A message arriving long after a large forward gap can raise a false suspicion; that costs one certificate round trip and the generation stays.
- Measured on the live broker: with a fresh bridge, the aware extension's certificate NBIRTH arrived before the live NBIRTH, so one `_status` with `online` `null` appears before the live NBIRTH's `_status`.

`JsonBridgeRecoveryTest` adds 12 tests, bringing the bridge suite to 45 tests in total. They cover scenario 9 (suspicion, new generation from a newer certificate, same generation kept, reordering and wrap unaffected, and live NBIRTH ending recovery), scenario 10 (restart output, DATA rejected before the certificate, alias restored from the DBIRTH certificate, and baseline from the first live DATA), scenario 11 (older DBIRTH certificate discarded and equal timestamp valid), scenario 12 (certificate does not make the edge online), reconnect, and certificates ignored outside recovery. In a mutation check, switching off reset suspicion fails 3 tests, removing the DBIRTH timestamp rule fails 1, not holding values STALE after a certificate fails 1, and having restart mark already STALE values fails 1. On a temporary HiveMQ CE broker with the Sparkplug Aware Extension 4.33.4, a live check verified three cases: in scenario 10, a second bridge instance republished the first instance's retained values as STALE (`BRIDGE_RESTART`), took the generation from the certificate with `online` `null`, and resolved an alias-only DDATA through the DBIRTH certificate to LIVE `seq` 3; in scenario 9, after `seq` 40 the edge sent `seq` 0, the bridge published `seqGaps` 1 and STALE (`SEQ_GAP`) values, subscribed to the edge's certificates again, kept the generation, and published `seq` 1 and 2 as LIVE; and on reconnect after a broker container restart, the STALE (`BRIDGE_RESTART`) output waited in the backlog until the publishing client reconnected, and the next live DATA brought the value back to LIVE.

### 10.3 Input profiles and digest judgement (fourth slice)

The fourth slice adds input profiles and digest judgement to `JsonBridgeCore` (scenarios 15 to 18).

**Configuration**
- The bridge fixes an `EdgeProfile` (`governed` or `generic`, allowed digest set, `ref`, `version`) per edge in configuration; an unlisted edge runs as `generic`.
- `SparkplugToJsonBridge` takes the profiles in a constructor.
- `EdgeProfile.load` reads a configuration file in the form `{"edges": {"<edge>": {"profile", "allowed", "manifests", "ref", "version"}}}`. Each listed `manifest.json` (path relative to the configuration file, using the same registry Muninn verifies against) adds its `contentSha256` to the allowed digest set, and the first `manifest.json` supplies `ref` and `version` when the entry leaves them out.
- The bridge compares digests in lower case.

**Judgement and blocking**
- The bridge judges the digest on every NBIRTH, certificate NBIRTH, and restart: `MISSING` without a definition, `UNCONFIGURED` without an allowed digest set, and otherwise `VERIFIED` or `MISMATCH`. `_status.profile` and `_status.definition` (observed digest, allowed digest set, result, `ref`, `version`) show the judgement.
- When a `governed` edge is not judged `VERIFIED` (including `MISSING` and `UNCONFIGURED`), the bridge blocks the generation's new values (DATA still consumes its `seq`), sets `ready` to `false`, and republishes the edge's earlier values as `STALE` (`DIGEST_MISMATCH`) with their original `definitionSha256` and generation.
- After a restart, the bridge judges the certificate NBIRTH against the current configuration, so a changed allowed digest set blocks the edge in the same way.
- For a `generic` edge, the bridge records the result and blocks nothing; it omits missing fields and does not fabricate `Quality` 192.

**`governed` sample checks**
- `governed` samples (DBIRTH and DATA values) require `Quality` as `Int32` with value 192, 0, or 500 and `ua_statuscode` as `UInt32`. Otherwise the bridge rejects the sample, increments `rejectedSamples`, and, if the topic's last value was `LIVE`, republishes it as `STALE` (`MISSING_METADATA`). A later valid sample returns the topic to `LIVE`. As an exception, a Q-wire v1 missing reading that carries neither `Quality` nor `ua_statuscode` is not rejected (per W3, it carries them only when a status was received) and is published as missing (`"value": null` with `missing_reason`), so the previous value is no longer used (W5); a missing reading with malformed `Quality` or `ua_statuscode` is still rejected.
- For `governed` DATA whose name and type are declared neither in a birth of this generation (DBIRTH per device, NBIRTH for `_node`) nor as a member of the `VERIFIED` definition, the bridge rejects the sample and increments `notInBirth`. The bridge reads definition members (name and type) from the NBIRTH definition JSON and compares types using the Tahu type name, matching Muninn's egress check. A type that differs from the declared one counts as not declared.
- Whenever a counter changes, the bridge publishes `_status` before the values of that message. The `rejectedSamples` and `notInBirth` counters carry over to the next NBIRTH and through a restart.

**Bridge choices and later slices**
- Bridge choice: blocking a `governed` edge republishes all values of the edge as `STALE` (`DIGEST_MISMATCH`), including ones already `STALE`, because the edge is online again and keeping an older NDEATH reason would mislead.
- Bridge choice: the bridge also uses `DIGEST_MISMATCH` for `MISSING` and `UNCONFIGURED` because the contract defines no separate reason for them.
- Re-verifying the definition bytes against a mounted registry (optional in §6) and the optional quarantine topic `uns/v1/_quarantine/...`, left out of the fourth slice, are implemented in §10.6.

`JsonBridgeProfileTest` adds 11 tests, bringing the bridge suite to 56 tests in total. They cover scenario 15 (digest outside the set, `governed` without a set, NBIRTH without a definition, restart with a new set), scenario 16 (rollout with both digests, no `DIGEST_MISMATCH`, new member published), scenario 17 (sample without `Quality`, malformed `Quality`, missing `ua_statuscode`), `notInBirth` (unknown name, member with another type, name declared by DBIRTH), scenario 18 (`generic` publisher), and the configuration file with a manifest. In a mutation check, switching blocking off causes 4 tests to fail, switching the metadata check off causes 2 to fail, switching the `notInBirth` check off causes 1 to fail, and judging every digest as `VERIFIED` causes 3 to fail. A live check ran against a temporary HiveMQ CE broker with profiles loaded from a configuration file whose allowed digest set came from a `manifest.json`: an NBIRTH with the allowed definition produced `VERIFIED` and a `LIVE` value with `quality` 192; a sample without `Quality` raised `rejectedSamples` to 1 and republished the value as `STALE` (`MISSING_METADATA`); a rebirth with another definition produced `MISMATCH`, `ready` `false`, and the earlier value republished as `STALE` (`DIGEST_MISMATCH`) with its original digest, and the next sample was not published.

### 10.4 Clearing vanished metrics (fifth slice)

The eleventh slice changed some of the rules in this section; where they differ, §10.10 applies.

The fifth slice adds the rule for metrics and devices that vanish from a new birth (scenario 19) to `JsonBridgeCore`. The bridge marks a topic as vanished in three ways:

- **Omitted from DBIRTH (way 1)**: When a DBIRTH leaves out a topic, the bridge immediately republishes every value topic of that device that the DBIRTH does not declare as STALE (`NOT_IN_BIRTH`) and marks it vanished. This also applies to a device rebirth inside the same generation.
- **New-generation candidate timeout (way 2)**: At a new generation (a live NBIRTH, or a certificate NBIRTH that opens a new generation), the bridge treats every value topic of an earlier generation as a candidate. For any candidate that no birth of the new generation declares and no sample refreshes within `vanishMillis`, `tick()` republishes it as STALE (`NOT_IN_BIRTH`) and marks it vanished. This covers Muninn, whose NBIRTH declares no values (§2): its NDATA refreshes the topics, so they never become STALE. It also covers a device that gets no DBIRTH in the new generation.
- **Omitted from a certificate DBIRTH (way 3)**: When the bridge knows a DBIRTH only from its certificate, for example after a reconnect in the same generation, every value topic of the device left out by this DBIRTH becomes a candidate as in way 2, from the device's next DATA on.
- **Named again**: When a later live or certificate birth names a candidate or vanished topic again, the topic is no longer a candidate or vanished. This holds even if the birth's own value is rejected or the edge is blocked. A value previously STALE (`NOT_IN_BIRTH`) is republished as STALE (`BRIDGE_RESTART`), or as STALE (`DIGEST_MISMATCH`) when the edge is blocked.
- **A DBIRTH that is not applied**: A DBIRTH of the current session that is newer than the known one names its values as in the rule above even when the bridge does not apply it. For example, it arrives after its DDEATH, or it looks like a duplicate because the NBIRTH before it is lost. A DBIRTH older than the certificate NBIRTH that opens the session only postpones the clearing of the values it names, until the next message shows which session continues.
- **Limit: messages of two sessions out of order**: After a reconnect or the new live NBIRTH, the broker can deliver a message of the previous session whose `seq` also fits the new session. The bridge tells them apart by time and certificates (§10.10). When these are not enough, an old value can appear as LIVE until the edge publishes that metric again.
- **Clearing a vanished topic**: Once `vanishMillis` elapses after a topic is marked vanished, the bridge clears it with an empty retained message. It does not clear the topic if a sample brings it back to LIVE or a birth names it again before then. While a DBIRTH that is not yet judged names the topic, the topic is not cleared. After a bridge restart, the wait for a restored STALE (`NOT_IN_BIRTH`) value starts again.
- **Wait as a bridge choice**: The wait `vanishMillis` is a bridge choice, set in `JsonBridgeCore.Settings` (`vanishMillis`) passed to `SparkplugToJsonBridge` and from the command line with `--vanish-millis=<n>` (§10.8; default 60 s, must be positive).
- **Pause while offline, recovering, or blocked**: While the edge is offline (after NDEATH), recovering (certificates, waiting for live DATA), or blocked (`DIGEST_MISMATCH`), the bridge marks nothing as vanished because the values already say why they are STALE. A topic already marked vanished is still cleared when its wait is over.

`JsonBridgeVanishTest` adds 8 tests with a manual clock, bringing the total to 64 bridge tests. They cover a metric left out of a new DBIRTH (marked and cleared once), an earlier-generation metric not refreshed in time, a vanished metric that comes back (not cleared), a device without a DBIRTH in the new generation, an NBIRTH that declares the metric (kept), an offline edge, a blocked edge, and the parameter check. In a mutation check, removing the DBIRTH rule fails 1 test, removing revival fails 1, marking while offline or blocked fails 2, and omitting removal of confirmed candidates fails 3. In a live check on a temporary HiveMQ CE broker, with the core's output published by a plain MQTT client and a 1 s wait, a new subscriber received `Level` retained as STALE (`NOT_IN_BIRTH`) after a DBIRTH without `Level`; after the wait, the empty retained message the core returned was published and a new subscriber no longer received `Level`, while `Temp` and `_status` remained.

### 10.5 Recovery delay alarm (sixth slice)

The sixth slice implements the §5 recovery delay alarm in `JsonBridgeCore`, raising the alarm level when an edge is not recovered within a set time after a suspected seq reset.

- **Recovery start and status shape**: While an edge waits for its certificate NBIRTH — after a suspected seq reset, after a bridge restart (`JsonBridgeCore.restore`), or after a broker reconnect (`JsonBridgeCore.reconnected`) — its `_status` carries a `recovery` object with `since` (bridge clock time in epoch milliseconds when the wait began) and `overdue` (boolean), starting with `overdue` set to `false`.
- **Overdue transition**: When `recoveryMillis` has passed and no certificate NBIRTH has arrived, `tick()` republishes `_status` once with `overdue` set to `true`. `since` keeps the original start time, and `ready` stays `false`.
- **Ending recovery**: The wait ends, and `recovery` disappears from the next `_status`, when the certificate NBIRTH is applied, when a live NBIRTH arrives, or when an NDEATH of the current session arrives (the edge is then known to be offline, so nothing is left to recover). A `_status` without `recovery` means the edge is not waiting for a certificate.
- **Timeout and bridge choices**: `recoveryMillis` is a constructor parameter of `JsonBridgeCore` (default 30 s, must be positive). `SparkplugToJsonBridge` has a constructor that takes it (defaulting to 30 s otherwise), and its timer already calls `tick()` periodically. `JsonBridgeMain` accepts an optional `--recovery-millis=<n>` (positive milliseconds, in any position), giving the full usage `JsonBridgeMain [--recovery-millis=<n>] <broker> <group> <bridgeId> [<profiles.json>]`; an invalid value or an unknown `--` option is a usage error (exit code 2). Because the contract only states that the alarm level is raised, the field name and shape `recovery {since, overdue}`, the 30 s default, and having two levels only (waiting, overdue) with no further steps are bridge choices. When overdue, the bridge does not resend certificate requests and does not change values; values stay STALE with their earlier reason.
- **Offline edges excluded**: An edge last known offline starts no recovery. "Last known offline" means the bridge saw its NDEATH, or at a bridge restart its retained `_status` had `online` set to `false` (JSON `false`, not `null`), and no live message from it has arrived since. Such an edge gets no `recovery` field at a bridge restart (`JsonBridgeCore.restore`) or a broker reconnect (`JsonBridgeCore.reconnected`), so no alarm is raised. A certificate NBIRTH alone does not change this, because certificates outlive NDEATH. The first live message (a live NBIRTH, or live DATA after a certificate) ends the offline state, and later reconnects start a recovery again. A retained `online` of `null` means the bridge did not know the edge's state, so it still starts a recovery. Treating retained `online` `false` as last known offline is a bridge choice.
- **DATA without a birth**: An edge last known offline that sends DATA again without a birth is now reported. As before, its DATA is still rejected until a birth arrives (NDEATH rule), but it is counted in `counters.dataWithoutBirth` (§10.7) and `_status` is republished; `online` stays `false` because DATA is not a birth.

Adding `JsonBridgeRecoveryAlarmTest` (6 tests, manual clock) brings the bridge tests to 70, and `mvn test` now runs 171 tests. The tests cover a live session having no `recovery` with `tick()` reporting nothing; a seq reset adding `recovery` with `since`, staying not overdue one ms before `recoveryMillis`, turning overdue exactly at `recoveryMillis`, reporting once, and clearing on the certificate NBIRTH; a restart without a certificate turning overdue and clearing on a live NBIRTH (with `ready` then `true`); a reconnect receiving the certificate in time and never turning overdue; an NDEATH ending an active recovery; and the parameter check. In the mutation check, not ending the recovery on the certificate NBIRTH fails 2 tests, and not starting it on restart and reconnect fails 2 tests. In a live check on 2026-12-14 against an eclipse-mosquitto 2.1.2 broker (no Sparkplug Aware Extension, so no certificate ever arrives) holding a retained LIVE `_status` and a LIVE value for edge `E1`, `JsonBridgeMain` started and republished `_status` with `online` `null`, `ready` `false`, and `recovery.overdue` `false`, and the value as STALE (`BRIDGE_RESTART`); 30.07 s later it republished `_status` with `recovery.overdue` `true` and the same `since`.

Excluding offline edges and `--recovery-millis` are covered by 4 new tests in `JsonBridgeRecoveryAlarmTest` and 3 tests in a new `JsonBridgeMainArgsTest`. The additions to `JsonBridgeRecoveryAlarmTest` test restarting an edge already offline (no recovery, no alarm, live NBIRTH still works), retained `online` `null` still recovering, reconnecting after NDEATH (no recovery), and a certificate not ending the offline state while live DATA does, bringing the bridge tests to 74. `JsonBridgeMainArgsTest` covers the default wait, the option in any position, and usage errors; `mvn test` now runs 178 tests. In a mutation check, starting the recovery at restart regardless fails 1 test, not marking an NDEATH'd edge offline at reconnect fails 1 test, and not ending the offline state on live DATA fails 1 test. A live check on 2026-12-14 against an eclipse-mosquitto 2.1.2 broker without the Sparkplug Aware Extension, with retained `_status` set to `online` `false` for edge `E1` and `online` `true` for edge `E2`, ran `JsonBridgeMain ... --recovery-millis=3000`: `E1`'s `_status` came back with `online` `null` and no `recovery`, with nothing more for it in the next 13 s, while `E2` got `recovery.overdue` `false` and, 3.04 s later, `recovery.overdue` `true`.

### 10.6 Quarantine topic and registry re-verification (seventh slice)

The seventh slice implements the two optional items of §6 in `JsonBridgeCore` and `EdgeProfile`: the quarantine topic and re-verification against a mounted registry, both off by default.

- **Enabling the quarantine topic**: `JsonBridgeCore.Settings` gains `quarantine` (default `false`). `JsonBridgeMain` takes a new flag `--quarantine` in any position; the full usage is now `JsonBridgeMain [--recovery-millis=<n>] [--quarantine] <broker> <group> <bridgeId> [<profiles.json>]`. `SparkplugToJsonBridge` has a constructor that takes `JsonBridgeCore.Settings`.
- **Quarantine message**: When a `governed` edge is blocked (judgement not `VERIFIED`), the values the bridge would otherwise drop — from that generation's NBIRTH, DBIRTH, NDATA and DDATA — are published non-retained, QoS 1, to `uns/v1/_quarantine/{group}/{edge}/{device|_node}/{metricPath}`. The message is the normal value message with `state` `QUARANTINED`, `quarantineReason` `DIGEST_MISMATCH`, the generation that was blocked, and `definitionSha256` set to the observed (refused) digest. Quarantine does not change the retained value topics, which keep the earlier `STALE` (`DIGEST_MISMATCH`) value. `_status` is still published first.
- **Quarantine scope and bridge choices**: Quarantined values skip the `Quality`/`ua_statuscode` check and the not-in-birth check, and change no counter (they are a copy of what was refused, kept for inspection). Only digest-blocked values go to quarantine; samples rejected for `MISSING_METADATA` or `notInBirth` on a `VERIFIED` edge do not. A `generic` edge is never blocked, so it never quarantines. Certificates are not quarantined. The field names `QUARANTINED` and `quarantineReason` are bridge choices; the contract names only the topic. As with ADR-0009 DLQ, this is quarantine, not deletion; because it is not retained, a consumer that is not subscribed at the time does not see it.
- **Enabling registry re-verification**: Configured per edge in the configuration file with `"verifyRegistry": true`. It requires `manifests` and no `allowed` list (every allowed digest must come from a registry pair). Each manifest path must be a file named `manifest.json`.
- **Verification rule and timing**: A registry pair is `recipe/<ref>/<version>/recipe-setpoints.yaml` (canonical definition bytes; the file name is opaque) and the sibling `manifest.json`. The pair verifies when the SHA-256 of the canonical bytes equals the manifest's `contentSha256` exactly (same comparison as Muninn's `ProvenanceVerifier`, so an upper-case digest in the manifest fails) and equals the observed digest. It is checked once at load (`EdgeProfile.load` refuses a pair that does not verify, so `JsonBridgeMain` exits with code 2), and again, reading the files from disk, at every digest judgement: live NBIRTH, certificate NBIRTH, and bridge restart.
- **Judgement and status reporting**: An observed digest that is in the allowed set but whose registry pair no longer verifies (changed bytes, changed manifest, missing file) is judged `MISMATCH`, so a `governed` edge is blocked as in §10.3. `_status.definition` gains `registry` (`VERIFIED` or `FAILED`), present only when re-verification is on and the observed digest is in the allowed set. During a rollout, each digest is checked against its own pair. When the pair verifies again, the next judgement is `VERIFIED`. The field name `registry` is a bridge choice.

The new `JsonBridgeQuarantineTest` adds 11 tests, bringing the bridge tests to 85; `JsonBridgeMainArgsTest` still has 3 tests (now covering `--quarantine`, and a flag with a value as a usage error), and `mvn test` now runs 189 tests. The quarantine tests cover off by default; blocked NBIRTH and NDATA published non-retained while the retained value stays `STALE`; no metadata check and no counter change; device values resolving DBIRTH aliases; and nothing quarantined for a `VERIFIED` edge or a `generic` edge. The registry tests cover a verified pair; canonical bytes changed after start blocking the next birth, missing manifest and upper-case manifest digest failing, and a restored pair judged `VERIFIED` again; re-checking at restart; no `registry` field when off; load refusals; and a rollout with one broken pair. A mutation check caught all 7 mutations: quarantine of blocked DATA removed (3 tests fail), metadata check applied to quarantine (2), registry check always passing (3), quarantine of blocked NBIRTH removed (2), quarantine published retained (1), load-time pair check removed (1), and case-insensitive manifest comparison (1). In a live check on 2026-12-14 against an eclipse-mosquitto 2.1.2 broker running `JsonBridgeMain --quarantine` with a `governed` edge `E1` and `verifyRegistry` on one pair, the first NBIRTH produced `_status` `result` `VERIFIED`, `registry` `VERIFIED`, and `LIVE` `Rpm` values; after the canonical file was overwritten, the next NBIRTH (same definition bytes) produced `result` `MISMATCH`, `registry` `FAILED`, `ready` `false`, the retained `Rpm` republished `STALE` (`DIGEST_MISMATCH`) with the old generation, and the new NBIRTH value and the next NDATA value (with `seq`) went to `uns/v1/_quarantine/G1/E1/_node/Rpm` as `QUARANTINED`; a new subscriber then received retained `_bridge`, `_status`, and `Rpm` only, and nothing under `_quarantine`.

### 10.7 Counting DATA without a birth (eighth slice)

The eighth slice updates `JsonBridgeCore` to report NDATA or DDATA rejected for lack of an accepted birth, while still rejecting it under contract §5 and publishing no value.

- **Counted and excluded cases**: Counted DATA comes from an edge the bridge has no state for (never saw a birth, no retained output, no certificate), an edge that is offline and not recovering (after its NDEATH or last known offline at a restart), or a device after DDEATH until its next DBIRTH. DBIRTH and DDEATH without a birth are not counted, nor is DATA while the edge is recovering (waiting for its certificate NBIRTH after a restart, reconnect, or suspected seq reset), because the recovery alarm (§10.5) already reports that.
- **Reporting and rate limit**: `_status.counters` adds `dataWithoutBirth`. Each counted DATA increments it by 1 and republishes `_status` at most once per `STATUS_INTERVAL_MILLIS` (1 s) per edge; if `_status` went out less than 1 s ago, `tick()` sends the deferred update once the second has passed. This counter is kept across births, like `rejectedSamples`, `notInBirth`, and `malformedMessages`, and is restored from the retained `_status` at a bridge restart. `seqGaps` starts again at 0 with a new live NBIRTH.
- **Edge with no state**: An edge with no state gets one whose `_status` has `online` `null` (no birth seen), `ready` `false`, and the configured profile. Because `online` is `null`, a later bridge restart starts a recovery for it (the §10.5 rule for `null`), and without a certificate it becomes overdue.
- **Bridge choices**: The name `dataWithoutBirth`, the 1 s interval, counting DATA rather than births or deaths, and leaving `online` unchanged (DATA is not a birth) are bridge choices. The Muninn gate judge (`scripts/check-json-bridge-muninn.py`) now expects all four counters at `0`.

The new `JsonBridgeDataWithoutBirthTest` adds 8 tests (manual clock), bringing the bridge suite to 93 tests and `mvn test` to 197, while two `JsonBridgeCoreTest` tests (scenario 6 and DATA before any birth) now assert that no value is published instead of an empty result. The cases cover reporting 0 in a live session; counting after NDEATH with a single deferred `_status` sent by `tick()` after 1 s and later messages sent immediately or deferred; keeping the counter across the next birth as DATA flows again; creating `_status` with `online` `null` and no `recovery` for an unknown edge; counting a device after DDEATH until its DBIRTH; not counting DBIRTH or DDEATH without a birth; not counting while recovering (restart and seq reset); and restoring the counter on restart of an offline edge while continuing to count. In a mutation check, all 9 mutations were caught: not counting offline edges (3 tests fail), not counting unknown edges (2), removing the rate limit (4), omitting the deferred `_status` in `tick()` (1), counting while recovering (1), not counting a device after DDEATH (1), not keeping the counter at a birth (1), not restoring the counter at restart (1), and counting births and deaths too (1). In a live check on 2026-12-14 with eclipse-mosquitto 2.1.2 and `JsonBridgeMain` (generic), after NBIRTH, NDATA, and NDEATH from `E1`, three further NDATA messages from `E1` were rejected and `_status` was republished with `dataWithoutBirth` 1, 2, 3 and `online` `false` (the publisher started a new process per message, so they were more than 1 s apart), and one NDATA from an unseen edge `E2` produced an `E2` `_status` with `online` `null` and `dataWithoutBirth` 1; in a second run restarted with `--recovery-millis=3000`, `E1` came back with its counter (2) and no `recovery` before its next NDATA raised it to 3, and `E2` entered `recovery` and became overdue 3 s later.

### 10.8 Wait options on the command line (ninth slice)

The ninth slice adds three command-line options to `JsonBridgeMain` for the reorder window and vanish wait.

- **Options and usage**: `JsonBridgeMain` accepts `--window-messages=<n>` (reorder window message limit, 1..127, default 16), `--window-millis=<n>` (reorder window time, default 500 ms), and `--vanish-millis=<n>` (vanish wait, default 60 s). With `--recovery-millis=<n>` and `--quarantine`, the full usage is `JsonBridgeMain [--window-messages=<n>] [--window-millis=<n>] [--vanish-millis=<n>] [--recovery-millis=<n>] [--quarantine] <broker> <group> <bridgeId> [<profiles.json>]`.
- **Parsing rules and settings**: Options may stand in any position, and each value must be a positive integer. A `--window-messages` value over 127 (or beyond the int range) is a usage error, as is an option without `=<value>`, a non-number, or an unknown `--` option (exit code 2). `JsonBridgeCore.Settings` gains `withWindowMessages`, `withWindowMillis`, and `withVanishMillis`.
- **Startup log and gate**: The startup log line prints every setting: window messages and ms, vanish, recovery, and quarantine. The gate passes no options, so it runs with the defaults.

`JsonBridgeMainArgsTest` grows from 3 to 4 tests (adding a test for the three options, including the bounds 1 and 127, and more usage errors); `mvn test` goes from 197 to 198, and bridge tests stay at 93, with 97 package and CLI tests passing locally. In a mutation check, 3 mutations were each caught: ignoring `--vanish-millis` (1 test fails), not turning an out-of-range error into a usage error (1), and not catching int overflow of `--window-messages` (1). In a live check on 2026-12-14 against eclipse-mosquitto 2.1.2, running `JsonBridgeMain --vanish-millis=2000 ... --window-millis=200 ... --window-messages=8` (options mixed with positional arguments) logged "window 8 messages / 200 ms, vanish 2000 ms, recovery 30000 ms, quarantine off". After a rebirth that left out `Rpm`, `Rpm` was republished STALE (`NOT_IN_BIRTH`) about 2.0 s after the new birth and cleared 2.04 s later. A skipped `seq` was declared as `SEQ_GAP` and the waiting message then applied, but arrival times were not recorded, so the 200 ms window itself was not measured live; unit tests cover the window.

### 10.9 Refusing a malformed DDATA (tenth slice)

The eleventh slice changed some of the rules in this section; where they differ, §10.10 applies.

The tenth slice updates `JsonBridgeCore` to check rule W22 of Muninn's Q-wire v2 contract (`docs/contracts/upstream/q-wire-v2.md`) for the whole DDATA before publishing any value, whereas before it checked `is_historical` on each metric alone and did not compare a message's sample numbers.

- **Checked messages**: A DDATA is checked when any metric carries `sample_stream`, `sample_seq`, `definition_sha256`, or `sampled_at`. On a `governed` edge, `is_historical` true alone also triggers the check; on a `generic` edge it does not, because `is_historical` is also a plain Sparkplug field that non-Muninn publishers may mix with live values. NDATA, births, and devices already known to send joining results (nothing from them is published) are not checked. The four property names are read as those of Q-wire v2 on a `generic` edge too, so a DDATA of a publisher that uses one of them with another meaning is refused. DATA rejected for lack of a birth is only counted under §10.7.
- **Malformed**: `sample_stream` or `sample_seq` is absent from a metric, differs across metrics, or has the wrong type; `sample_stream` is not a lowercase UUID; `sample_seq` is outside 0 to 2^53 - 1; `is_historical` differs across metrics; or `is_historical` is true and `definition_sha256` is absent, differs, or is not the current session's definition SHA-256.
- **Handling and reporting**: No value is published, and already published values stay as they are because the message says nothing usable about them. The message's `seq` still counts, leaving no gap. `_status.counters` adds `malformedMessages`; each refused message adds 1 and `_status` is published at once. The counter persists across births and is restored from retained `_status` on bridge restart. It is also counted on a blocked edge, and it is not sent to the quarantine topic when quarantine is on.
- **Bridge choices**: The name `malformedMessages`, counting messages instead of metrics, and the `governed` condition for `is_historical` are bridge choices. The Muninn gate judge (`scripts/check-json-bridge-muninn.py`) now expects all five counters at `0`.

`JsonBridgeMalformedDdataTest` adds 16 tests, `JsonBridgeRecoveryTest` adds 92 for reconnects (§10.2), `JsonBridgeVanishTest` adds 29 for vanished topics, `BridgeConnectionLossTest` adds 13 for lost and refused connections, and `BridgeReconnectToClosingBrokerTest` adds 2 for a broker that closes connections at once. `JsonBridgeReconnectModelTest` adds 2 tests and `JsonBridgeVanishModelTest` adds 3 that mix reconnects, births, and message orders at random with fixed seeds. In total, `mvn test` ran 386 tests at that time. In the 2026-12-29 measurements, 20 `generic` edges were connected directly to HiveMQ CE with the real Sparkplug Aware Extension 4.33.4, and the bridge was connected through a TCP proxy. While the bridge was cut off, every edge restarted with another definition and alias. None of the cases below showed a wrong LIVE value. 6 of 6 cuts of both connections recovered within 3.4 s, and 6 of 6 cuts of the subscribing connection alone recovered within 2.5 s. All 5 broker restarts recovered within 1.8 s after the edges were back. Both 25 s broker pauses recovered within 6.0 s, and an 80 s broker stop recovered within 1.5 s. When the edges restarted with their clocks set back, all 5 rounds recovered within 37 s. On HiveMQ CE without certificates, the values stayed STALE until the next live NBIRTH and were LIVE within 0.7 s after it. For comparison, on 2026-12-28 the earlier code did not recover from 4 of 5 cuts and published 11,255 wrong LIVE values. Without certificates, it published 32,526 new values as LIVE in the old generation in 3 cuts. A separate defect was found with the broker restart: when a starting broker, or a proxy in front of it, accepts a connection and closes it immediately, the connecting thread of Paho 1.2.5 never ends, and once all 16 pool threads are taken the bridge cannot connect again; `LateHangUpSockets`, which Muninn and Forseti also use, prevents this on `tcp://`. In W22, on the same broker with the extension, six kinds of broken DDATA were each rejected as a whole and counted, a correct replay was neither published as a current value nor counted as an error, and the correct messages before and after were published with no seq gap.

### 10.10 Judging the session of each message (eleventh slice)

In the eleventh slice, the new class `SessionJudge` keeps, for each edge, a record of the live messages and birth certificates that arrived and which session (before, current, next) each may belong to. `JsonBridgeCore` checks every value against it before publishing. After a restart or Rebirth, messages of two sessions can arrive mixed, and with the Sparkplug Aware extension the certificate of a birth nearly always arrives before the live birth (measured on HiveMQ CE: 7,983 of 8,000, by up to 18.9 ms in normal traffic, and by up to 488 ms under a burst of load).

**Premises**

- **One broker connection**: One broker, one edge connection, and message order within a topic is kept. Clusters, bridged brokers, and shared subscriptions are out of scope.
- **Gap before a restart**: The timestamps of the old session's last message and the new NBIRTH are more than 5 ms apart. Measured with the real Muninn on 2026-12-31: at least 1,498 ms in 32 reconnects and at least 2,732 ms in 22 process restarts. The smallest value measured at a Rebirth was 14 ms.
- **Clock**: Timestamps do not go back from one session to the next.

**Rules**

- **LIVE condition**: A value is LIVE only when its message is known to belong to the current session and no later message of its device is waiting. Otherwise, it is `STALE` (`BRIDGE_RESTART`). No new `staleReason` was added.
- **Return without a new sample**: When the doubt is gone, the bridge publishes the same value as LIVE again. A value that was replaced in the meantime, or is STALE for another reason, is not restored.
- **Time to decide**: When messages arrive in order, the decision is made at most two reorder windows (1,000 ms) and one `tick()` (100 ms) after the last message, or 1.1 s with the default settings. When messages arrive out of order and the evidence is not enough, the value stays STALE until the next data.
- **Messages in order**: Messages that arrive in order are read in that order. A certificate arriving ahead of its live message is not treated as a sign of disorder.
- **Signs of disorder**: A time that goes back by more than 5 ms and a `seq` that does not follow the previous one are signs of disorder.
- **Certificates in a live session**: The bridge also uses certificates while the session is live, to detect the next session and to confirm a device's names. If the live NBIRTH does not follow the certificate within the reorder window, a reset is suspected (§10.2).
- **DATA while waiting for a birth**: DATA that arrives while the bridge waits for a birth is not published at once. Its record is kept, and it is applied if the late NBIRTH shows that it follows.
- **Names after a gap**: On a broker with certificates, a DBIRTH may be among the lost messages after a `seq` gap. The bridge requests the certificates again, and DDATA with only aliases waits until the names are confirmed. At most 256 DDATA messages wait for one device. When the limit or the reorder window is passed, the device's values become STALE (`SEQ_GAP`).
- **Unreadable metric**: A metric without a datatype cannot be read. The other metrics of the message are published. `malformedMessages` increases by 1 for the message, and the LIVE values of that device that the message did not update become STALE (`MISSING_METADATA`).
- **Failure while handling a message**: A live message that cannot be decoded, and an exception in the core, no longer close the input connection. `malformedMessages` increases by 1 and all LIVE values of the edge become STALE (`SEQ_GAP`). A certificate that cannot be decoded is only logged. An exception in `tick()` affects only its own edge.
- **Backlog limit**: When 100,000 output messages wait to be sent, the bridge drops its input connection. After the backlog is sent, it reconnects and recovers the sessions.
- **Broker without certificates**: Judgment by live messages works in the same way. Steps that request certificates receive no answer. After a reconnect, values stay STALE until the next live NBIRTH.

**Limits**

- **Restart within 5 ms**: If the gap premise does not hold, a value can be LIVE in a wrong generation, a value can be LIVE under a wrong metric name when the device declares its aliases again shortly before the restart, a value of the old session can stay LIVE, or a value can stay STALE until the next data. An edge other than Muninn must be measured before it is used.
- **Messages out of order**: When messages arrive up to 500 ms out of order, a wrong LIVE value can remain until the next data. In 150,000 random histories with new seeds, this happened in 9 cases, compared with 10,027 in the version before this slice.
- **Old value shown as LIVE**: With the same disorder, the share of time in which a value stays LIVE after a newer one has arrived was at most 3.72% in the four random models (before this slice, at most 8.13%).
- **Values hidden**: Values are STALE part of the time while the session is not certain. In the models, whose edges restart very often, this was 0.09% to 11.32% of the time with messages in order, and 8.65% to 36.67% with messages up to 500 ms out of order (before this slice, 0.02% to 12.57% and 6.79% to 42.48%).
- **No session number**: Messages carry no session number, so two histories with the same content and order cannot be told apart.
- **Cost**: About 20 to 24 microseconds per message (before this slice, 2 to 8).

**What consumers should do**

- Do not use the output for control or interlocks.
- Treat a value as current only when its `state` is LIVE, the `_status` of its edge has `ready` true, and the bridge topic has `online` true.
- When the `generation` changes, do not act on the first value alone: wait for one more sample of the same generation.
- Treat STALE as "not known", not as "unchanged". A STALE value can become LIVE again without a new sample.
- For an edge that sends rarely, request a Rebirth when a value matters and its last sample is old. The new births show the current values.

On 2026-12-31, the bridge ran against real brokers. With 20 `generic` edges on HiveMQ CE and the Sparkplug Aware extension 4.33.4, no wrong LIVE value appeared in 6 cuts of both connections, 6 cuts of the subscription, 22 broker restarts, 2 pauses, 1 stop, and 5 restarts of the edges with the clock set back. All values returned: within 1.6 s after the broker restarts, within 2.4 s after the cuts, and within 34 s after the clock was set back. Without certificates, the values stayed STALE until the next live NBIRTH in all 5 cuts and returned within 0.6 s after it. With the real Muninn, no wrong LIVE value appeared in 24 reconnects and 22 process restarts. The Muninn gate (`scripts/run-json-bridge-muninn-gate.sh`) passed on the node path and with `--device`.

`mvn test` now runs 730 tests, 599 of them in the `uns` package. New are `JsonBridgeOrdersTest`, `JsonBridgeRestartOrdersTest`, `JsonBridgeCertificateFirstTest`, `JsonBridgeQuietEdgeTest`, `JsonBridgeDoubtfulValueTest`, `JsonBridgeUnreadableMetricTest`, and `JsonBridgeScrambledTest`. `JsonBridgeScrambledTest` runs 10,000 random message orders with fixed seeds and fails when the number of wrong LIVE values grows; its upper bounds are not zero. Passing all tests does not mean that no wrong value is possible in any order.
