# ADR-0001 — Primary Host STATE + store-and-forward vs the multi-consumer contradiction (English translation)

- Status: **Accepted**
- Date: 2026-06-03
- Evidence: direct experiment (`src/.../StateStoreForwardDemo.java` + `PrimaryHost`/`SfEdgeNode`), HiveMQ CE. *(Original Korean: [ADR-0001-primary-host-store-and-forward.md](ADR-0001-primary-host-store-and-forward.md))*

## Context

Sparkplug's Store-and-Forward (S&F) mechanism is gated on the liveness STATE of a **single Primary Host** (`spBv1.0/STATE/{hostId}`, retained JSON online/offline). When the host goes offline, the edge node accumulates data in a local buffer and flushes it in order upon recovery so the system of record does not miss data.

However, a Unified Namespace (UNS) connects many independent consumers (MES, historian, real-time analytics, ERP) in an n:m topology, creating an architectural contradiction over which consumer should be designated as the Primary Host.

## Empirical Verification

Lossless delivery verified via `StateStoreForwardDemo`:

- Scenario: host online → edge publishes LIVE data (seq 1, 2) → host goes offline gracefully (graceful STATE offline) → edge node **buffers** seq 3, 4, 5 (held undelivered) → host returns online → edge node **flushes in order** → host receives **all of seq 3, 4, 5** → LIVE data resumes at seq 6. (exit code: 0)

## Findings & Mitigations

Two concurrency and ordering defects were identified and resolved during the experiment:

1. **Deadlock when flushing from the Paho callback thread**
   - **Cause:** Calling synchronous `client.publish` inside the STATE receive callback (the communications thread) caused mutual blocking at seq=4.
   - **Mitigation:** Isolate the flush on a separate worker thread. Snapshot the buffer inside the lock, and publish over the network asynchronously outside the lock.
2. **Backlog loss from publishing STATE online before subscribing to data topics**
   - **Cause:** The consumer published STATE online before subscribing to the data topics, so the edge's fast flush outran subscription establishment and the early backlog was lost (initially only seq=3 arrived).
   - **Mitigation:** Enforce ordering so the host finishes subscribing to `spBv1.0/<group>/#` before publishing STATE online, ensuring 3, 4, 5 all arrive.

## Decision

- **Single Store-and-Forward target:** Designate exactly one system of record (typically the historian or UNS persistent recording layer) as the Primary Host, and gate store-and-forward solely on its availability.
- **Do not try to make every consumer primary:** Doing so is semantically contradictory because an edge cannot satisfy N STATE signals at once.
- **Separate state synchronization for other consumers:** General analytics and dashboard consumers operate as best-effort live subscribers and recover current state via Sparkplug-aware broker certificates (ADR-0002), not via store-and-forward.
- **Clear split of roles and responsibilities:**
  - Primary Host Store-and-Forward: guarantees *completeness* of the recording layer.
  - Aware-Broker Retained Certificate: provides immediate *current state* synchronization for arbitrary consumers.
  This role split is the governance answer to the Sparkplug (n:1) ↔ UNS (n:m) gap.

## Consequences

- **Primary Host identity is a governance decision:** Because edge configuration binds to a single `primaryHostId`, which layer operates as the system of record must be documented in the namespace standard (`namespace-standard.md` §8).
- **Multi-consumer state recovery:** Current-state synchronization for consumers joining at arbitrary times depends on ADR-0002 (Aware Broker).
- **Flush QoS trade-off:** The flush QoS choice (0 vs 1) is a completeness trade-off; when strict recording-layer completeness is required, configure flush delivery with QoS 1 and a persistent disk buffer.
- **Code lessons:** Never publish from a Paho callback thread (snapshot under the lock, then publish from a separate thread), and consumers must subscribe first and then declare STATE online.

## Links

- Source code: [`src/main/java/yggdrasil/sparkplug/`](../../src/main/java/yggdrasil/sparkplug/) — `src/main/java/yggdrasil/sparkplug/{PrimaryHost,SfEdgeNode,StateStoreForwardDemo}.java`
- Related ADR: ADR-0002 (Late Joiner state synchronization) — thematically paired, as both govern how consumers obtain state
