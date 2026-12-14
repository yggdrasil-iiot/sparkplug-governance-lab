# ADR-0012 — Runtime drift detection (detect-only) / post-deployment observability (English translation)

- Status: **Accepted**
- Date: 2026-06-11
- Relations: the **runtime counterpart** of ADR-0007 (the pre-deployment gate). Code: `src/.../drift/`, shell `DriftMonitor`, demo `DriftMonitorDemo.java`. *(Original Korean: [ADR-0012-runtime-drift-detection.md](ADR-0012-runtime-drift-detection.md))*

## Context

ADR-0007 enforces UDT data contracts **pre-deployment, shift-left** via the schema registry and a fail-closed CI gate. However, after deployment in the runtime environment, an observation mechanism is required to monitor in real time whether the `NBIRTH` payloads actually flowing at runtime match the registered schema contracts (source of truth), whether equipment that came in with unauthorized modification has entered the environment, whether a node has been silent for an extended period (staleness), and what the namespace-wide schema conformance rate is.

Two governance principles drive this: *make governance observable — what isn't seen isn't followed*, and *in OT, observe rather than block at runtime*. Under the OT uptime-first principle, runtime observation must operate as pure passive observation without blocking actual control and telemetry traffic inline.

## Decision

1. **Detect-only, non-invasive runtime observation.** Monitors traffic via a **passive subscription** to `spBv1.0/#`. It performs no republishing, no message dropping, and no DLQ routing, and causes no interference or disruption to live OT data flows (**OT data is never dropped**). It emits only audit records, event alerts, and governance health metrics.
2. **Schema drift detection (observed `NBIRTH` definition vs. registry source of truth).** `TemplateAdapter` extracts the `NBIRTH` `_types_/<ref>` Template into an observed `UdtDefinition` and compares it against the central registry's latest canonical definition (`DefinitionStore.latest` / `latest(ref)`). Five schema-drift kinds are classified:
   - `UNREGISTERED`: schema not registered in the registry.
   - `VERSION_DRIFT`: version number mismatch.
   - `UNKNOWN_MEMBER`: extra member observed that is not defined in the canonical definition.
   - `MISSING_MEMBER`: registered member declared in the canonical definition is absent.
   - `TYPE_DRIFT`: common member with a mismatched data type.

   (The `DriftKind` enum has a sixth value, `STALE`, covering the time dimension below.) These five schema-drift kinds represent raw deviations, not `CompatMode` semantics.
3. **Time-dimension liveness tracking (`LivenessTracker`).** Tracks each node's last-seen timestamp (`lastSeen`), with an injected clock for deterministic unit tests. A node is `STALE` when it is not dead and `now - lastSeen` strictly exceeds the configured threshold. Receiving `NDEATH` pauses tracking of a node (`markDeath`), excluding it from staleness checks, and a new message restores tracking and clears death (`markSeen`).
4. **Namespace-wide governance health snapshot (`GovernanceHealth`).** Provides real-time snapshot metrics aggregating total nodes, conformant nodes, namespace conformance rate over distinct nodes, drift counts per kind, and stale node count.

## Consequences

- **Closed-loop governance:** Governance becomes *observable* at runtime. Combining the pre-deployment CI gate (ADR-0007) with post-deployment runtime observation (this ADR) **closes the policy feedback loop** — policy definition, enforcement in CI, and runtime verification.
- **Boundary with the ADR-0009 `ContractValidator` (Kafka egress gate):**
  - **ADR-0009:** a data-plane gate at the Kafka egress that validates messages against a `UdtDefinition` contract passed by the caller (without reusing the ADR-0007 `CompatMode` verdict) and routes violations to the DLQ instead of the main topic.
  - **This ADR:** a monitoring/observability plane across the entire UNS — passive, detect-only, and non-blocking — that compares against `DefinitionStore.latest` as source of truth, adds `VERSION_DRIFT`, `UNREGISTERED`, and `STALE` (time dimension), and emits global governance health metrics and audit records.
- **Implementation limits:**
  - **Detect-only:** no blocking, no DLQ routing, and no dropping of OT data.
  - **Node-level scope:** tracks at the group/edge level, not the device level.
  - **Per-metric `NDATA` value drift out of scope:** statistical or value-level drift on individual metrics inside `NDATA` is out of scope; observed schemas come from `NBIRTH` only, and `NDATA` only marks liveness.
  - **Single-process PoC:** runs as a single-process observation daemon (not distributed or HA), with **unsynchronized** audit and liveness collections — the Paho callback thread writes while `report()` reads from the caller thread (safe for the sequential demo; concurrent collections are out of scope).
  - **Registry reuse:** reuses the ADR-0007 registry rather than maintaining an independent source of truth.
  - **Testing scope:** the `DriftMonitor` shell is not unit-tested and is verified by the live HiveMQ demo; the `drift` package has unit tests (`GovernanceHealthTest`, `LivenessTrackerTest`, `SchemaDriftDetectorTest`).

## Links

- Code: [`src/main/java/yggdrasil/sparkplug/drift/`](../../src/main/java/yggdrasil/sparkplug/drift/)
- Shell/demo: [`DriftMonitor.java`](../../src/main/java/yggdrasil/sparkplug/DriftMonitor.java), [`DriftMonitorDemo.java`](../../src/main/java/yggdrasil/sparkplug/DriftMonitorDemo.java)
- Prior: ADR-0007 (schema registry gate), ADR-0009 (Kafka egress DLQ gate)
