# ADR-0008 — Schema↔data separation (#608) + property/quality governance (#607/#603) (Sparkplug 4.0 concept prototype) (English translation)

- Status: **Accepted (prototype)**
- Date: 2026-06-10
- Relations: reuses the ADR-0007 registry as the "external schema authority"; reuses the retained state-on-connect pattern from ADR-0002. Code `src/main/java/yggdrasil/sparkplug/spb40/`, demo `Spb40Demo.java`. *(Original Korean: [ADR-0008-schema-data-separation.md](ADR-0008-schema-data-separation.md))*

## Context

The Sparkplug 4.0 standardization discussion (eclipse-sparkplug/sparkplug #599–#610, 2026-05) is converging toward OPC UA semantics, with three core strands:

1. **[#608](https://github.com/eclipse-sparkplug/sparkplug/issues/608) Definition messages (schema↔data separation)**
2. **[#607](https://github.com/eclipse-sparkplug/sparkplug/issues/607) Payload-level properties (declaring metadata such as engineering units)**
3. **[#603](https://github.com/eclipse-sparkplug/sparkplug/issues/603) Richer qualities (per-metric data quality)**

This reflects the growing recognition of industrial OT information-model governance at the standard specification level. This ADR explores and pre-validates these next-generation concepts as working code.

## Prototype Scope and Constraints

Sparkplug 4.0 is an **unreleased** specification undergoing standardization and its final wire format is **not final**. This implementation is a **proof-of-concept prototype (PoC)** that models these next-generation *concepts* using Sparkplug 3.0 primitives (Template and PropertySet) — it is not a formal specification implementation, and the eventual 4.0 wire format may differ. This caveat is stated in both the demo banner and here.

## Decision

1. **Schema separation and single retained publish (#608-like).** Instead of inlining full large UDT definitions into every NBIRTH, a Definition built from the central registry (the source of truth, ADR-0007) is published **once, retained**, to `spBv1.0/{group}/DEFINITION/{edge}/{ref}`. Data payloads carry only a thin schema reference (`schemaRef`, e.g. `Motor@1.1.0`). Consumers learn the schema once from the retained Definition on connect (the same shape as the ADR-0002 state-on-connect pattern).
2. **Deterministic metric alias convention.** Aliases are derived deterministically from the immutable member order of the ADR-0007 `UdtDefinition` (`alias = i + 1`), so no redundant alias mapping table needs to be sent on the wire and both sides reconstruct it identically.
3. **Metadata contract declaration (#607-like).** Member engineering units (`engUnit`) are formally declared in the Definition's PropertySet.
4. **Quality status projection (#603-like).** Thin metrics carry a `quality` property (StatusCode-like: GOOD/STALE/BAD), enabling consumers to detect BAD/STALE/missing quality and flag or quarantine them as governance violations.
5. **BIRTH-storm (thundering-herd) mitigation.** With the schema removed from the birth path, reconnect/rebirth NBIRTH bandwidth drops significantly: measured **328 B (inline types) vs 162 B (schemaRef)** per birth in this PoC (**166 B saved per birth**). This directly addresses the thundering-herd problem when a broker restart causes every node to re-BIRTH at once.

```mermaid
sequenceDiagram
    participant R as Schema Registry (authority)
    participant E as Edge Node
    participant B as HiveMQ (retained)
    participant C as Consumer
    R->>E: build Definition (Motor@1.1.0)
    E->>B: DEFINITION - retained, published once
    E->>B: thin NBIRTH - schemaRef + alias-only (162 B vs 328 B inline)
    E->>B: NDATA - alias-only (RBE)
    B->>C: retained DEFINITION, learn() = NEW
    B->>C: duplicate DEFINITION, learn() = UNCHANGED (idempotent)
    B->>C: thin NBIRTH/NDATA, resolved via schemaRef
```

### Wire-behavior findings (worth noting for #608)

- **Retained Definitions are delivered twice** to a consumer that is both subscribed live and receiving the retained copy (retained-on-subscribe + live publish in the same session). Consumer-side schema learning must therefore be **idempotent**. `SchemaResolver.learn()` returns `LearnResult` (`LEARNED_NEW`, `UNCHANGED`, or `REDEFINED`):
  - `LEARNED_NEW` — first time seeing this `ref@version`: store the definition.
  - `UNCHANGED` — same `ref@version`, identical content: an idempotent no-op (retained re-delivery or republish).
  - `REDEFINED` — same `ref@version`, *different* content: an **immutability violation**; the original definition is kept (first definition wins) and the consumer prints a line stating that the DEFINITION redefinition was rejected as an immutability violation (a governance signal, not a silent overwrite).
- Upstream issue eclipse-sparkplug/sparkplug#608 (Definition Message, opened 2026-05-27) proposes a **Config ID** that must be updated whenever the definition changes and must be present in every BIRTH/DEATH/DATA message; this prototype instead uses a **versioned reference** (`name@semver`). The trade-off: a Config ID detects change cheaply but says nothing about *what* changed; a versioned ref (`name@semver`) ties redefinition handling to an external authority and allows ADR-0007 compatibility checks.

## Consequences

- **Information-model governance:** schema authority (registry), metadata contract (`engUnit`), and runtime quality (`quality`) become first-class pipeline elements, with consumer-side resolution and validation implemented as working code.
- **OPC UA mapping with explicit loss boundaries:** Sparkplug's 3-state quality is a compressed *projection* of the 32-bit OPC UA StatusCode (and Uncertain is not the same as STALE). When lossless preservation is required, the raw StatusCode is carried verbatim alongside it as a UInt32 property; `engUnit`/EURange map to metric PropertySets, not Template Parameters (see ADR-0010).
- **Limitations (PoC scope):** node-level UDTs only — the code publishes NBIRTH and NDATA only (no DBIRTH/device messages), full-member publishes only, no runtime drift admission (a dynamic runtime schema-evolution approval engine is deferred to follow-up work), and the final Sparkplug 4.0 wire format may differ.

## Links

- Code: [`src/main/java/yggdrasil/sparkplug/spb40/`](../../src/main/java/yggdrasil/sparkplug/spb40/)
- Live demo: [`src/main/java/yggdrasil/sparkplug/Spb40Demo.java`](../../src/main/java/yggdrasil/sparkplug/Spb40Demo.java)
- Prior: ADR-0002 (state restoration on connect / late joiner), ADR-0007 (schema registry gate)
- Referenced by: ADR-0010 (OPC UA to UDT mapping — reuses this Definition/thin codec)
