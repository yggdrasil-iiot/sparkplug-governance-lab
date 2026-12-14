# ADR-0006 — edge_node_id / MQTT client-id global uniqueness (English translation)

- Status: **Accepted**
- Date: 2026-06-03
- Evidence: direct experiment (`src/.../StolenSessionDemo.java`), HiveMQ CE. *(Original Korean: [ADR-0006-edge-node-id-uniqueness.md](ADR-0006-edge-node-id-uniqueness.md))*

## Context

The Sparkplug B specification identifies an edge node on the network by the combination of `group_id` and `edge_node_id`, and the MQTT `client_id` is usually derived from this identifier scheme.

In a large manufacturing plant or a brownfield site where many system integrators (SIs) and vendors coexist, issuing the same identifier twice can cause broker-level session collisions and abnormal state transitions.

## Empirical Verification

Using `StolenSessionDemo`, we tested a scenario in which two EdgeNode instances (A and B) with the same `group_id` and `edge_node_id` (and therefore the same `client_id`) connect sequentially:

- Instance A connects normally and publishes NBIRTH; the host receives it.
- Instance B attempts to connect with the **same `client_id`**.
- The broker forcibly disconnects the existing connection, instance A (`connection lost (32109) EOFException` — MQTT session takeover).
- Because instance A's disconnect is ungraceful, the broker publishes its pre-registered LWT (Last Will and Testament) message, **NDEATH**, and the host receives it.
- As instance B establishes its session, a new **NBIRTH** is published, and the host receives NBIRTH again.
- Resulting host receive sequence: **NBIRTH(A) → NDEATH(A) → NBIRTH(B)**.

When both instances stay alive with automatic reconnection enabled, this pattern repeats periodically, resulting in **flapping (a birth/death message storm)**.

## Findings

- **Impact of MQTT 3.1.1 takeover semantics:** Under the MQTT 3.1.1 specification, a new connection with an existing `client_id` causes the broker to **drop the old connection**. A takeover-induced drop is treated as ungraceful, so the broker broadcasts the pre-registered LWT Will message (**NDEATH**) unintentionally.
- **State integrity corruption:** An identifier collision is not a one-off communication fault. It causes continuous **state oscillation** (the device appears to go offline and come back online repeatedly), telemetry data attribution pollution, consumer confusion, and false alarms in upper monitoring systems.

## Decision

- **Enforce enterprise-wide unique identifiers:** `edge_node_id` and the derived MQTT `client_id` must be globally unique across the enterprise and strictly verified at device provisioning time.
- **Apply a hierarchical namespace naming convention:** Encode the physical and logical hierarchy using `:` as the level separator — `group_id` as `{Enterprise}:{Site}:{Area}` (e.g. `Acme:Busan:Press`) and `edge_node_id` as `{Line}:{Cell-or-Gateway}` — to prevent collisions across physical and logical domains at the source (→ namespace standard §2, §3).
- **Operate a central identifier registry:** Manage device identifier issuance and ownership in a central registry to prevent duplicate issuance across vendors and system integrators.
- **Broker-level monitoring and defense:**
  - Apply `client_id` allowlist-based ACLs.
  - Introduce **flap detection and alerting** (detecting frequent reconnects within a short window) to catch storms early.

## Consequences

- **Provisioning governance:** The provisioning and registry process becomes a governance artifact, and an identifier duplicate check becomes a required prerequisite step when onboarding equipment and configuring edge gateways.
- **Broker monitoring:** Broker monitoring gains flap detection.
- **Namespace standard alignment:** Identifier uniqueness is directly tied to namespace naming; the naming rules and constraints are specified in the namespace standard (namespace standard §3).

## Links

- Code: [`src/main/java/yggdrasil/sparkplug/StolenSessionDemo.java`](../../src/main/java/yggdrasil/sparkplug/StolenSessionDemo.java)
- Naming convention: [namespace-standard §3](../namespace-standard.en.md)
