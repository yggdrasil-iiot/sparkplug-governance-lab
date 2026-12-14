# ADR-0005 — UDT (Template) versioning / schema governance (English translation)

- Status: **Accepted**
- Date: 2026-06-03
- Evidence: direct experiment (`src/.../UdtDemo.java`), Tahu 1.0.14 / HiveMQ CE. *(Original Korean: [ADR-0005-udt-versioning-schema-governance.md](ADR-0005-udt-versioning-schema-governance.md))*

## Context

UDTs (Sparkplug Templates) are the core data model that defines composite equipment structures in a UNS. Definitions and instances are transmitted in NBIRTH payloads, and the specification provides a `version` field.

As equipment data models continuously evolve across an enterprise, multiple sites, and heterogeneous vendors, a core architectural challenge is how to govern and version UDT definitions, control definition changes, and guarantee backward compatibility.

## Empirical Verification

`UdtDemo` was used to test a version-change scenario for a "Motor" UDT:

- **v1.0:** def {Rpm: Double, Running: Boolean} + parameter Location; instance Motors/Motor1 {Rpm=1500, Running=true}.
- **v2.0:** same def with **member Temperature: Double added**, version="2.0"; instance carries Temperature=65.4.

The receiving host decoded both versions cleanly, with the definition/ref/version/parameters/members structure preserved intact.

## Findings

1. **`version` is a free-form string with no protocol enforcement.** Under the specification, `version` is merely a free-form string; neither the broker nor the protocol enforces Semantic Versioning (SemVer) rules or compatibility semantics ("1.0"/"2.0" is convention only).
2. **No central schema registry.** Because the NBIRTH payload is the only delivery path and source of a UDT definition, a consumer that missed the initial NBIRTH or was built against an earlier version (v1) has no authoritative reference to validate incoming data against.
3. **Unconstrained schema changes.** When members are added, removed, or change type (e.g. between v1 and v2), the broker and protocol perform none of (a) compatibility checking, (b) field migration, or (c) rejection of incompatible payloads. Consuming systems assuming v1 can suffer runtime errors or break silently.
4. **Drift risk between heterogeneous models.** SCADA-native UDTs (such as Ignition UDTs) and raw Sparkplug Templates are separate models, creating a dual-definition inconsistency (drift) risk during conversion between them.

## Decision

- **External schema registry governance:** Consolidate the single source of truth for UDT definitions in an external schema registry (`registry/udt/`) under Git version control, governed with review (ownership, approval, history). Treat `_types_/` included in NBIRTH as *wire truth*, not *source of truth*.
- **Semantic Versioning (SemVer) enforced by governance:**
  - Backward-compatible member addition: increment the minor version (preserving compatibility for existing consumers).
  - Member removal or data type change: increment the major version (breaking change).
  - **Separate `templateRef` on breaking changes:** When a change breaks compatibility, assign a new `templateRef` (e.g. `Motor` → `Motor2`) to protect existing v1 consumers.
- **Consumer-side major version validation:** Consumers compare the received version's major number against their expectation. Unknown major versions are rejected and alerted; on an unexpected breaking change, the consumer quarantines the instance and raises an alert.
- **CI compatibility gate:** CI gates UDT definition changes for compatibility (additive-only within a major version).

## Consequences

- **Governance outside the protocol:** The governance burden lives outside the protocol (Sparkplug will not stop you), so the central registry, CI gate (ADR-0007), lint tools, and policy documents are the actual controls compensating for the schema validation that the Sparkplug specification does not provide.
- **Namespace standard alignment:** UDT ownership, versioning procedures, and `templateRef` separation conventions are codified in the namespace standard (`namespace-standard.md` §5).
- **Basis for upper-level information model mapping:** When mapping OPC UA information models to Sparkplug UDTs, this versioning convention serves as the backbone for governing the mapping (ADR-0010).

## Links

- Code: [`src/main/java/yggdrasil/sparkplug/UdtDemo.java`](../../src/main/java/yggdrasil/sparkplug/UdtDemo.java)
- Related ADRs: ADR-0007 (schema registry gate — implemented as a working enforcement mechanism), ADR-0010 (OPC UA to UDT mapping)
