# ADR-0002 — Late-joiner state-on-connect: rely on a Sparkplug-Aware broker (English translation)

- Status: **Accepted** (assuming a multi-consumer UNS)
- Date: 2026-06-03
- Evidence: direct A/B experiment (`src/.../LateJoinerExperiment.java`), HiveMQ CE 2026.5. *(Original Korean: [ADR-0002-late-joiner-state-on-connect.md](ADR-0002-late-joiner-state-on-connect.md))*

## Context

Sparkplug clients do **not publish NBIRTH retained.** So while an edge is quiet after its birth, a **late-joining consumer** receives no current state right after subscribing. A UNS has arbitrary consumers (MES, historian, analytics, new dashboards) late-joining all the time — "know the current state immediately on connect" is a governance requirement.

## Experiment

The same code (`LateJoinerExperiment`) against two brokers. Measured: *while the edge is silent after NBIRTH, does a late subscriber to `spBv1.0/<group>/#` + `$sparkplug/certificates/#` receive current state within 3 s?*

- **A (non-aware):** HiveMQ CE with only the Allow-All extension.
- **B (aware):** A + `hivemq-sparkplug-aware-extension:4.33.4` (free OSS, prebuilt release).
  Run: `docker compose -f docker-compose.yml -f docker-compose.aware.yml up -d --force-recreate`

## 3. Findings (measured evidence)

| | Current state on subscribe | Evidence |
|---|---|---|
| **A non-aware** | ❌ NO | received topics = `[]`; NBIRTH arrives only after publishing a rebirth NCMD |
| **B aware** | ✅ YES | immediately receives retained `$sparkplug/certificates/spBv1.0/.../NBIRTH/...` (136 B) |

Broker log (B): `Extension "Sparkplug Aware Extension" version 4.33.4 started successfully`. The aware extension mirrors `NBIRTH` as a retained message under `$sparkplug/certificates/#`. See the follow-up section below for `DBIRTH` and `NDEATH` behavior.

### 3.1 Follow-up: certificate lifecycle (2026-12-13)

`AwareCertLifecycleExperiment` (`src/main/java/yggdrasil/sparkplug/AwareCertLifecycleExperiment.java`) measured certificate lifecycle behavior on HiveMQ CE 2026.5 with `hivemq-sparkplug-aware-extension` 4.33.4 (default extension config). One synthetic edge (Tahu encoder) goes through five steps. After each step, a fresh clean-session subscriber subscribes to `$sparkplug/certificates/#` and `spBv1.0/Yggdrasil/#` and records what arrives within `2.5 s`. All certificates arrived with the retain flag set, and nothing retained arrived on `spBv1.0/#`.

| Step | Edge action | What the late subscriber received |
| --- | --- | --- |
| S1 | Publishes `NBIRTH` (`bdSeq` 0, definition `v1`) + `DBIRTH` (device `D1`, `Temp=20.5`) + `DDATA` (`Temp=21.0`), stays connected and silent | `NBIRTH` certificate + `DBIRTH` certificate (`Temp=20.5`; later `21.0` not reflected) |
| S2 | Publishes `NDEATH` (`bdSeq` 0) and disconnects | Same two certificates; no `NDEATH` certificate |
| S3 | New session (`bdSeq` 1) publishes `NBIRTH` (definition `v2`), no `DBIRTH` | New `NBIRTH` certificate + previous session's `DBIRTH` certificate (old `DBIRTH` timestamp is about `8 s` earlier than new `NBIRTH` timestamp) |
| S4 | Connection drops without `DISCONNECT`; broker publishes Will `NDEATH` (`bdSeq` 1) | Both certificates still delivered |
| S5 | Restarted process reuses `bdSeq` 0 and publishes `NBIRTH` (definition `v3`) + `DBIRTH` | Both certificates replaced; `DBIRTH` and `NBIRTH` payload timestamps are equal (same millisecond) |

1. `NDEATH` is not mirrored, and certificates persist after death. In the extension source at tag `4.33.4` (`SparkplugPublishInboundInterceptor.java`, lines 43-44), each `NBIRTH` and `DBIRTH` is forwarded to the system topic with the retained flag, while `NDEATH` only has its timestamp rewritten. Certificates carry message expiry `sparkplug.systopic.msgExpiry` (default `4294967296 s`). Because certificates remain after both clean `NDEATH` (S2) and Will `NDEATH` (S4), a certificate is not evidence that the edge is online.
2. Certificates hold birth-time values, not current values. In S1, after `DDATA` (`Temp=21.0`) is published, the `DBIRTH` certificate still carries the original `Temp=20.5` payload.
3. A previous session's `DBIRTH` certificate can remain alongside a new `NBIRTH`. In S3, when the new session sends `NBIRTH` without `DBIRTH`, the late subscriber receives the new `NBIRTH` certificate together with the earlier session's `DBIRTH` certificate. A consumer that rebuilds state from certificates should discard a `DBIRTH` certificate whose payload timestamp is strictly earlier than the same edge's `NBIRTH` certificate timestamp.
4. Reusing `bdSeq` 0 after a restart replaces both certificates. In S5, sending a new `NBIRTH` and `DBIRTH` with `bdSeq` 0 overwrites both retained certificates. Their payload timestamps are equal to the same millisecond, so equal timestamps are valid.

Run command: start the aware broker (`docker compose -f docker-compose.yml -f docker-compose.aware.yml up -d --force-recreate`), then run `mvn -q exec:java -Dexec.mainClass=yggdrasil.sparkplug.AwareCertLifecycleExperiment` (override broker URL with `-Dbroker=tcp://host:port`, default `tcp://localhost:1883`).

### 3.2 Follow-up: many edges (2026-12-14)

`AwareMultiEdgeExperiment` (`src/main/java/yggdrasil/sparkplug/AwareMultiEdgeExperiment.java`) measured certificate isolation and collection across multiple edges after recreating the broker container (`--force-recreate`; the data volume and earlier retained messages carried over, see §3.4) on HiveMQ CE 2026.5 and `hivemq-sparkplug-aware-extension` 4.33.4 with its default configuration. All births are published with QoS 1; after each step, a new clean-session subscriber subscribes to the filter shown and records messages for `2.5 s`.

| Step | Edge action | What the late subscriber received |
| --- | --- | --- |
| M1 | Three edges, each with device `D1` (`Yggdrasil/E1`, `Yggdrasil/E2`, and `Yggdrasil2/E1` with the same edge ID in another group), each publish `NBIRTH` + `DBIRTH`(`D1`) with different values | On `$sparkplug/certificates/#`: 6 certificates on 6 distinct topics, each keeping its own edge's values (`Temp` `20.5`, `30.5`, `40.5`) |
| M2 | `Yggdrasil/E1` publishes graceful `NDEATH` and disconnects | The same 6 certificates |
| M3 | `Yggdrasil/E2` loses its connection and the broker publishes its Will `NDEATH` | The same 6 certificates |
| M4 | `Yggdrasil/E2` opens a new session (`bdSeq=1`) and publishes `NBIRTH` (definition `y2-v2`) without `DBIRTH` | Only the `Yggdrasil/E2` `NBIRTH` certificate changed; the other five, including the old `Yggdrasil/E2` `DBIRTH`, were unchanged |
| M5 | No new edge action (wildcard filter check) | `$sparkplug/certificates/spBv1.0/Yggdrasil/NBIRTH/+` received 2 (both `Yggdrasil` `NBIRTH`s); `$sparkplug/certificates/spBv1.0/+/DBIRTH/E1/+` received 2 (the `E1` `DBIRTH` from each group) |
| M6 | 50 edges in group `Scale` each publish `NBIRTH`, then graceful `NDEATH` and disconnect | On `$sparkplug/certificates/spBv1.0/Scale/#`: 50 certificates on 50 distinct topics, the last `25 ms` after subscribing. A second run with `-Dedges=500` received 500 of 500, the last `154 ms` after subscribing (single local Docker broker; not a performance claim) |

1. Certificates are stored per group, edge, and device topic, so the same edge ID in another group or the same device ID under another edge do not overwrite each other.
2. One edge's `NDEATH`, Will, or rebirth does not change other edges' certificates.
3. The leftover `DBIRTH` certificate after M4 (publishing `NBIRTH` without `DBIRTH`) matches §3.1 finding 3 and applies per edge.

Run command: With the aware broker started as in §3.1, run `mvn -q exec:java -Dexec.mainClass=yggdrasil.sparkplug.AwareMultiEdgeExperiment` (edge count: `-Dedges=<n>`, default `50`; broker address: `-Dbroker=tcp://host:port`).

### 3.3 Follow-up: short certificate expiry (2026-12-14)

`AwareCertExpiryExperiment` (`src/main/java/yggdrasil/sparkplug/AwareCertExpiryExperiment.java`) measured certificate expiry after changing `sparkplug.systopic.msgExpiry=10` (shipped default `4294967296`) in the extension's `conf/config.properties`. One edge (`Yggdrasil/ExpiryEdge`) stays connected throughout with no `NDEATH`. Each late subscriber is a new clean-session MQTT 3.1.1 client that subscribes to that edge's certificate topics and records messages for `1 s`.

| Step | Edge action | What the late subscriber received |
| --- | --- | --- |
| X1 | Publishes `NBIRTH` + `DBIRTH`(`D1`) and stays connected (late subscriber connects every `2 s`) | At `2.3`, `4.3`, `6.3`, and `8.3 s` after the birth: both certificates; at `10.3`, `12.3`, `14.3`, and `16.3 s`: none, while the edge was still connected |
| X2 | At about `18 s`, publishes `NDATA` and `DDATA` without rebirth | None |
| X3 | Publishes `NBIRTH` + `DBIRTH` again (same `bdSeq=0`) | A late subscriber `1.4 s` later received both certificates |

1. Certificate expiry counts from the birth, not from the edge's last message. Data messages (`NDATA`, `DDATA`) do not renew it, so a connected but quiet edge loses its certificates after `msgExpiry` seconds; only a new birth restores them.
2. With a short `msgExpiry`, a late subscriber or a restarted JSON bridge cannot recover the state of an edge whose birth is older than `msgExpiry`. The expiry must be longer than the longest expected interval between births, or left at the default.
3. With `10 s` configured, the certificates disappeared between `8.3 s` and `10.3 s` after the birth; the exact moment was not measured.

Run command: Copy the extension's `conf/config.properties` with `sparkplug.systopic.msgExpiry=10`, start the aware broker with it, and run `mvn -q exec:java -Dexec.mainClass=yggdrasil.sparkplug.AwareCertExpiryExperiment` (`-Dwindow=<s>` sets how long X1 polls, default `16`).

### 3.4 Follow-up: broker restart (2026-12-14)

`AwareCertRestartExperiment` (`src/main/java/yggdrasil/sparkplug/AwareCertRestartExperiment.java`) measured whether certificates survive a broker restart on HiveMQ CE 2026.5 and `hivemq-sparkplug-aware-extension` 4.33.4 with its default configuration. The class has two modes so the broker can be restarted between them: `seed <definition>` connects an edge `Yggdrasil/RestartEdge`, publishes NBIRTH and DBIRTH(D1) with QoS 1, and drops the connection without NDEATH or DISCONNECT; `check <label>` starts a new clean-session subscriber and records that edge's certificates for 2.5 s. Because the `hivemq/hivemq-ce` image declares `/opt/hivemq/data` as a volume and the lab compose file mounts no named volume there, Docker attaches an anonymous volume to the container.

| Step | Broker action | What the late subscriber received |
| --- | --- | --- |
| R0 | No restart (`seed v1`) | Both certificates (definition `v1`) |
| R1 | `docker restart` (SIGTERM, then start), same container and data volume | Both certificates (`v1`). On the first run, the subscriber's count at the end of the 2.5 s window was 1 while both certificates were printed; across three repeated restarts (definition `v5`), both arrived within the window each time |
| R2 | New `seed v2`, then `docker kill` (SIGKILL) and `docker start`, same container and data volume | Both certificates (`v2`) |
| R3 | New `seed v3`, then `docker compose up -d --force-recreate hivemq-ce` (new container, same anonymous data volume carried over) | Both certificates (`v3`) |
| R4 | New `seed v4`, then `docker compose rm -sf hivemq-ce` and `docker compose up -d hivemq-ce` (new container with a new anonymous data volume) | No certificates |

1. Certificates are stored as retained messages in the broker's data directory (`/opt/hivemq/data`), so they survive a restart, a kill (`SIGKILL`) followed by start, and a container recreate that keeps the data volume (`--force-recreate`). They are lost when the data volume is replaced (removing the container, `docker compose down`, or moving to a new host). A production broker that must keep certificates needs a persistent data volume.
2. After such a loss, the JSON bridge cannot recover edges from certificates until each edge publishes a new birth; in the meantime, its recovery alarm (contract §10.5) reports overdue.
3. An edge reconnecting after a broker restart normally publishes a new NBIRTH anyway; this experiment drops the edge on purpose to observe what the broker kept on its own.
4. Because `--force-recreate` keeps the data volume, the experiments in §3.1–§3.3 that started with `--force-recreate` did not start from an empty retained store. Each used its own edge names and topic filters, and the counts reported there are what the subscribers received.

Run command: start the aware broker as in §3.1, run `mvn -q exec:java -Dexec.mainClass=yggdrasil.sparkplug.AwareCertRestartExperiment -Dexec.args="seed v1"`, restart the broker in one of the ways above (`docker restart sparkplug-hivemq-ce`, etc.), and run it again with `-Dexec.args="check R1"`.

### 3.5 Real Muninn edge: evidence from the JSON bridge gate (2026-12-14)

No new experiment class was added. The evidence comes from the JSON bridge gate `scripts/run-json-bridge-muninn-gate.sh` (procedure and records in `docs/reproduce/json-bridge-muninn.md`), which runs the Bifrost OPC UA simulator -> real Muninn edge -> HiveMQ CE 2026.5 with the Sparkplug Aware Extension 4.33.4 -> `JsonBridgeMain` and judges the result with `scripts/check-json-bridge-muninn.py`. It runs on the node path and, with `--device`, on the device path (`DBIRTH`/`DDATA`). The gate passed on both paths locally (Windows Docker Desktop, 2026-12-13 and 2026-12-14) and in GitHub Actions (runs 49172215812, 49174467212, and 49187084349 on 2026-12-13/14), and is run manually before merging changes to Muninn or Bifrost.

1. **NBIRTH certificate recovery after bridge restart (phase 4)**: Phase 4 kills the bridge and restarts it while Muninn keeps running and does not publish a new birth. The restarted bridge reports definition A `VERIFIED`, online and ready, in the same `generation` as phase 1, with the observed digest of A. Because the bridge derives `generation` from the NBIRTH timestamp and `spBv1.0/...` messages are not retained, the original NBIRTH, including Muninn's `governed_definition` metric, could only have come from the `$sparkplug/certificates/...` NBIRTH certificate.
2. **DATA recovery in the same generation and DBIRTH certificate (phase 4)**: Phase 4 also checks that the next DATA brings every value back to `LIVE` in the same `generation`. Because the bridge rejects DATA without an accepted birth, on the device path this also means the bridge restored the device session from Muninn's DBIRTH certificate.
3. **Muninn restart and `bdSeq` 0 reuse (phase 6)**: Phase 6 restarts Muninn; `bdSeq` is 0 again and the bridge opens a new `generation`, which is consistent with §3.1 finding 4 (a restarted process reusing `bdSeq` 0 replaces the certificates); the gate does not check the certificate replacement itself.

Not covered by the gate: whether Muninn's certificates remain after its NDEATH or Will (phase 5 checks only the bridge output); a Muninn restart that leaves an old DBIRTH certificate (Muninn sends DBIRTH with every NBIRTH in device mode); hierarchy encoding (B) topics; several Muninn processes on one broker; a short `msgExpiry` with Muninn.

## Decision

In a multi-consumer UNS, **guarantee "current state on connect" via a Sparkplug-Aware broker.** Do not assume plain Sparkplug provides it.

- Consumers that need current state subscribe (read-only) to `$sparkplug/certificates/#`.
- **Do not use rebirth (NCMD) as the standard late-join mechanism** — it forces the edge to republish, and per-consumer requests become a **rebirth storm** (cost grows with consumers — ties into ADR-0001). Aware-broker retained certs scale independently of consumer count.

## Consequences

- **The broker becomes a governed component:** "is it aware?" is a requirement. Options: HiveMQ aware extension / HiveMQ Enterprise. (Default Mosquitto etc. are non-aware → unsuitable.) Vendor/configuration governance item.
- **`$sparkplug/certificates/#` is a parallel read-only namespace** consumers must know about → codified in the namespace standard.
- **Security:** read ACL governance for the certificates topics.
- **Limits (follow-up work):** The 2026-06-03 measurement covered `NBIRTH` only. The 2026-12-13 follow-up (`AwareCertLifecycleExperiment`) added `DBIRTH`, graceful and Will `NDEATH`, `bdSeq` reuse, and cross-session certificate consistency, and the 2026-12-14 follow-ups added many edges up to 500 (`AwareMultiEdgeExperiment`) and a short `sparkplug.systopic.msgExpiry` (`AwareCertExpiryExperiment`). Broker restart is measured in §3.4 (`AwareCertRestartExperiment`); certificate recovery with a real Muninn edge is covered by the JSON bridge gate (§3.5) for the cases listed there; clusters and many edges under load remain unmeasured.

## Links

- Code: [`src/main/java/yggdrasil/sparkplug/LateJoinerExperiment.java`](../../src/main/java/yggdrasil/sparkplug/LateJoinerExperiment.java), [`src/main/java/yggdrasil/sparkplug/AwareCertLifecycleExperiment.java`](../../src/main/java/yggdrasil/sparkplug/AwareCertLifecycleExperiment.java), [`src/main/java/yggdrasil/sparkplug/AwareMultiEdgeExperiment.java`](../../src/main/java/yggdrasil/sparkplug/AwareMultiEdgeExperiment.java), [`src/main/java/yggdrasil/sparkplug/AwareCertExpiryExperiment.java`](../../src/main/java/yggdrasil/sparkplug/AwareCertExpiryExperiment.java), [`src/main/java/yggdrasil/sparkplug/AwareCertRestartExperiment.java`](../../src/main/java/yggdrasil/sparkplug/AwareCertRestartExperiment.java)
- Extension: https://github.com/hivemq/hivemq-sparkplug-aware-extension
- Related: ADR-0001 (multi-consumer role split)
