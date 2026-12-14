# ADR-0007 — Schema registry gate / data-contract enforcement (English translation)

- Status: **Accepted**
- Date: 2026-06-09
- Relations: implements ADR-0005 (the decision) as a **working enforcement mechanism**. Registry value types remain in `src/main/java/yggdrasil/sparkplug/schema/`; the runnable historical gate and demo (`SchemaGateDemo.java`) are in `legacy/pre-bifrost/`, with package `yggdrasil.sparkplug.legacy`. (Note: the core verification logic of the extracted gate `SchemaGate` and `CompatibilityChecker` was later formally moved to [Bifrost](https://github.com/yggdrasil-iiot/bifrost).) *(Original Korean: [ADR-0007-schema-registry-gate.md](ADR-0007-schema-registry-gate.md))*

## Context

ADR-0005 established the architectural principle of governing UDT data models with an external schema registry, Semantic Versioning (SemVer), and a CI verification gate.

However, the initial `UdtDemo` stage lacked automated validation for schema changes and only demonstrated the *gap* — incompatible changes could silently replace schemas without being blocked beforehand. This ADR enforces that decision in running code by defining a gate mechanism that mechanically validates data contracts before deployment.

## Decision

1. **The registry is the source of truth.**
   - Data contract definitions at `registry/udt/<ref>/<semver>.json` serve as the authoritative source of truth.
   - NBIRTH `_types_` sent over the network is treated as wire truth and extracted via `TemplateAdapter` for comparison against the registry.
2. **Policy-as-code.**
   - Compatibility mode is declared in `registry/policy.json` using the Confluent vocabulary (`FORWARD`, `BACKWARD`, `FULL`, `NONE`); `registry/policy.json` is `{ "mode": "FORWARD" }`.
   - **UNS default = `FORWARD`**: because edge producers evolve schemas ahead of downstream consumer upgrades, the policy guarantees forward compatibility so existing consumers can read new data without loss.
   - Compatibility rules: adding fields is allowed (satisfies `FORWARD`); removing fields or changing data types is classified as a breaking change, requiring a new `templateRef` and a major version bump (ADR-0005's `Motor` → `Motor2`).
3. **Shift-left gate.**
   - The `SchemaGate` CLI compares a proposed definition against the latest registered version (`DefinitionStore.latest` returns the highest SemVer).
   - When a breaking change is detected, it **exits non-zero**, blocking the CI build and deployment pipeline before defects reach the runtime field environment (it never drops OT data at runtime).
4. **Fail-closed.**
   - Uncertain states — a missing `policy.json`, a file I/O error, or a parse failure — never pass validation and immediately exit with exit code 2.

## Consequences

- **Deterministic governance enforcement:** Architecture contracts are enforced deterministically in CI/CD via exit codes outside the protocol, rather than relying on process documents or guidelines.
- **Aligned with the Sparkplug 4.0 direction:**
  - **#608 Definition messages** (schema↔data separation) move toward specifying an external schema authority; this registry serves as a PoC of that role.
  - Metadata extensions (**#607** payload properties / `PropertySet`) can also be governed within this registry framework.
- **Limits (PoC scope):** Single filesystem-based disk registry, a single major line per `templateRef` (a breaking change gets a new `templateRef` such as `Motor2`; `registry/udt/` holds `Motor` 1.0.0 and `Motor2` 2.0.0), and no automated data or instance migration. Runtime drift detection is out of scope here (that is ADR-0012).

## Links

- Code (registry value types, still here): [`src/main/java/yggdrasil/sparkplug/schema/`](../../src/main/java/yggdrasil/sparkplug/schema/)
- Gate (extracted to bifrost in `0b9b1ae`): bifrost [`gates/SchemaGate.java`](https://github.com/yggdrasil-iiot/bifrost/blob/main/gates/src/main/java/yggdrasil/bifrost/gates/SchemaGate.java) · [`core/schema/CompatibilityChecker.java`](https://github.com/yggdrasil-iiot/bifrost/blob/main/core/src/main/java/yggdrasil/bifrost/core/schema/CompatibilityChecker.java)
- Demo: standalone legacy copy [`SchemaGateDemo.java`](../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/SchemaGateDemo.java) — how to run it: [README › Running](../../README.md#running)
- Registry: [`registry/`](../../registry/)
- Related ADRs: ADR-0005 (UDT versioning), ADR-0010 (OPC UA to UDT mapping)
