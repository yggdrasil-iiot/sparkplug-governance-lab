# ADR-0010 — OPC UA information model → Sparkplug UDT mapping governance and Loss Ledger (English translation)

- Status: **Accepted (PoC)**
- Date: 2026-06-10
- Relations: reuses the ADR-0007 registry as the UDT authority and the ADR-0008 (#608/#607/#603) Definition/thin codec as the wire; consistent with ADR-0005 (UDT SemVer); cross-referenced from the namespace standard §2 (ISA-95) / §5 (UDT). Code `src/.../opcua/`, demo `OpcUaUdtBridgeDemo.java`. *(Original Korean: [ADR-0010-opcua-udt-mapping.md](ADR-0010-opcua-udt-mapping.md))*

## Context

For an enterprise UNS to carry rich OT semantics intact, the OPC UA **information model** (ObjectType single inheritance + `HasInterface` multiple inheritance + NodeId identifiers + `EURange`/`EngineeringUnits` metadata + 32-bit `StatusCode` + 100 ns/1601 epoch `DateTime`) must be mapped onto Sparkplug **UDTs** (flat templates without inheritance, edge-local integer aliases, ms/1970 epoch `DateTime`, 3-state quality).

Because the two type systems differ in structural expressive power, this conversion is inherently **lossy**. Most Sparkplug/UNS practitioners come from the IT/MQTT side and never touch the OPC UA type system. This ADR establishes an engineering standard for governing that OT↔IT seam systematically through **working code**, a quantitative **loss ledger** (`LossLedger`), and deterministic flattening rules.

The PoC demonstrates the full round trip live using Eclipse Milo: live browse → `OpcUaTypeMapper` → `UdtDefinition` and `LossLedger` → ADR-0008 #608-style retained Definition publishing and thin `NDATA` transmission → consumer typed view reconstruction and side-channel data extraction (demo exits 0).

## Decision

### Loss boundary as a first-class artifact (Loss Ledger)

- The DataType mapping engine (`UaDataTypeMapper`) classifies each member by **LossClass** (`CLEAN`, `PRECISION_LOSS`, `TYPE_IDENTITY_LOSS`, `SIDE_CHANNEL_REQUIRED`) and aggregates the results in a `LossLedger`. `UaDataType` covers 11 representative OPC UA built-in DataTypes (`Boolean`, `Int32`, `UInt32`, `Int64`, `Float`, `Double`, `String`, `DateTime`, `Guid`, `LocalizedText`, `StatusCode`) plus `UNKNOWN`; together they cover all four `LossClass` categories.
- The `LossLedger` summary format is `"N members: X clean / Y side-channel preserved / Z type-identity lost"`. The demo prints a per-member ledger together with this summary; the demo model produces `9 members: 8 clean / 1 side-channel preserved / 0 type-identity lost`, making honesty about loss a visible artifact.
- **Lossless data preserved in parallel via side-channel properties:**
  - `ua_statuscode` (`UInt32`) — preserves the original 32-bit raw `StatusCode`. Even an `Uncertain` status that the #603-style Sparkplug quality projection flattens to `GOOD` remains fully recoverable from the severity bits. For each side-channel member, the demo prints the raw `ua_statuscode` in hexadecimal, its severity name, and the quality projection, noting that the truth is in `ua_statuscode`.
  - `ua_ticks` (`Int64`) — preserves the original 100 ns/1601 epoch ticks of `DateTime` members verbatim. Sparkplug ms/1970 truncation loses 10,000× time resolution plus the epoch, so sequence-of-events and sub-millisecond fidelity are recovered from these ticks.
- A pure `OpcUaThinCodec` transparently builds the side-channel as an extended `PropertySet` without changing the ADR-0008 `ThinCodec` (leaving its interface, signatures, and tests untouched).

### Deterministic flattening rules (`TypeFlattener`)

Member ordering is established deterministically as follows, and this order serves directly as the input to metric alias assignment (`alias = i + 1`):

1. Target's own members (declaration order)
2. Supertype chain's own members (upward traversal)
3. Interface members linked via `HasInterface` in interface order (including interface supertype chains)

- **Subtype override (most-derived wins):** When a member with the same name appears on both a derived type and a supertype, the most-derived declaration's type and engineering metadata are adopted with its position fixed, and both `OWN` and `SUPERTYPE` are recorded in provenance. This is an override, not a conflict.
- **Interface deduplication and conflict resolution:** When multiple interfaces declare a member with the same name and type, they are consolidated into a single `FlatMember` (with both `INTERFACE` entries recorded in provenance). When their types conflict, a `Conflict` is explicitly recorded and a deterministic fallback is applied (first occurrence adopted; never dropped).
- **ObjectType-own members take precedence:** When an ObjectType's own member collides with an interface member of the same name, the ObjectType member wins (when `OWN`/`SUPERTYPE` is involved it is treated as an override, not a conflict).

### Next-generation Sparkplug mapping alignment (#608/#607/#603)

- **#608 Definition:** Aligned isomorphically with OPC UA's separation of `TypeDefinition` from instances. The ADR-0007 registry serves as the authority, and the retained Definition is the wire truth.
- **#607 PropertySet:** Maps OPC UA `EngineeringUnits` (`EUInformation`) and `EURange` to Sparkplug metadata (`engUnit`/`engLow`/`engHigh`).
- **#603 Quality:** Projects OPC UA `StatusCode` severity onto Sparkplug's 3-state quality (`GOOD`, `STALE`, `BAD`) as a lossy compression (see Scope limitations below).

### Alias assignment policy (alias = flattening order)

Aliases are `i + 1` in the deterministic flattening order, isomorphic to ADR-0008's `DefinitionCodec.aliasOf` (round-trip verified). An alias is an edge-local identifier within a `BIRTH`, not a portable `NodeId`. Alias stability is a governance policy (protecting consumers that cache across a missed rebirth and keeping historian keys stable), not a correctness invariant.

## Scope limitations

- **Diamond-inheritance traversal limit (out of scope, documented):** `TypeFlattener` does not maintain a visited-set. If a node or interface is reachable via two diamond paths, it is traversed twice, which can produce duplicated provenance or spurious `Conflict` reports. Because OPC UA type graphs are acyclic, infinite loops or crashes do not occur. This pattern does not arise in the PoC model, and the general fix (per-node visited-set plus provenance merge) is out of PoC scope.
- **Multi-server alias namespacing (design only, out of scope):** Aggregating multiple OPC UA servers under a single edge causes each server to emit overlapping aliases, violating edge-scope uniqueness. The central registry must namespace alias spaces per server/source. Because exercising this requires multiple servers, it is recorded as design only.
- **BIRTH-time definition freeze gap:** The entire ObjectType is browsed and its members are frozen at `BIRTH` time. Because OPC UA address spaces are dynamic, members appearing after `BIRTH` require redeclaration via a rebirth (which worsens `BIRTH` storms). This PoC performs a one-shot browse-and-freeze only.
- **Prevalence of `HasInterface` multiple inheritance in practice:** OPC UA Part 3 defines single-inheritance semantics only for ObjectTypes; multiple inheritance occurs only via `HasInterface` (and `HasAddIn`), introduced in OPC UA 1.04. Machinery (OPC 40001) and DI (OPC 10000-100) nameplates (`IVendorNameplateType`/`ITagNameplateType`) are all interface-based, making interface flattening effectively table stakes on information-model-rich servers. Conversely, flat tag servers (Kepware-style) have no ObjectTypes at all, so ObjectType→UDT mapping is moot there and out of scope.
- **Semantic loss in the `Uncertain` → `GOOD` quality projection:** Generic `Uncertain` can be interpreted under the specification as an on-time usable value and therefore projects to `GOOD` in Sparkplug quality (a loss); only `UncertainLastUsableValue`-class codes map to `STALE`. `Uncertain ≢ STALE` — treating them as equivalent causes a historian to misread an on-time value as stale. Consumers requiring accurate field diagnostics must read the `ua_statuscode` side-channel, where the lossless truth is always preserved (and verified in the demo by decoding the severity bits).
- **Other non-goals:** Flat tag-server folder browsing, RBE ↔ OPC UA subscription impedance (polling only), single-`seq` serialization across multiple servers, `ModellingRule` enforcement (metadata preserved only), nested `Structures` → nested UDTs, all 25 built-in DataTypes (the 11 representative ones cover all four `LossClass` values), and error handling, reconnect, or HA.

## Consequences

- **Transparent governance of OT information models:** Mapping the OPC UA type system (inheritance, `HasInterface` multiple inheritance, `NodeIds`, `EURange`, `StatusCode`) to Sparkplug UDTs exists as working code with a quantitative `LossLedger`, proving the reliability of OT-IT data integration in code rather than only on paper. Direct reuse of ADR-0007 (authority) and ADR-0008 (#608/#607/#603) keeps this decision consistent with the rest of the ADR series.
- **Verification hermeticity:** Separating live Milo-based OPC UA server integration (`OpcUaBrowser`/`OpcUaInstanceReader`/demo) from the pure core (`UaDataTypeMapper`/`TypeFlattener`/`OpcUaTypeMapper`/`LossLedger`/`OpcUaThinCodec`) yields a 100% reproducible TDD unit test suite with no external service dependencies, while still covering conflict cases that live fixtures cannot easily produce.
- **Explicit loss boundary:** Documenting all known limits (diamond traversal, multi-server alias namespacing, `BIRTH`-time freeze, `Uncertain` projection) upholds the core design principle of exposing the loss boundary rather than hiding it.

## Links

- Code (pure + shells): [`src/main/java/yggdrasil/sparkplug/opcua/`](../../src/main/java/yggdrasil/sparkplug/opcua/)
- Live demo: [`src/main/java/yggdrasil/sparkplug/OpcUaUdtBridgeDemo.java`](../../src/main/java/yggdrasil/sparkplug/OpcUaUdtBridgeDemo.java)
- Simulator: [`opcua-sim-server.py`](../../opcua-sim-server.py)
- Prior: ADR-0005 (UDT SemVer), ADR-0007 (registry gate), ADR-0008 (#608/#607/#603), [namespace-standard §2/§5](../namespace-standard.en.md)
