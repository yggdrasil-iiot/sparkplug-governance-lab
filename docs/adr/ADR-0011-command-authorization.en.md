# ADR-0011 — NCMD command authorization / layered policy-as-code (English translation)

- Status: **Accepted**
- Date: 2026-06-11
- Relations: enforces the NCMD command permission matrix as working code; reuses the fail-closed CLI pattern of the schema gate (ADR-0007); divides identity responsibility on the basis of Edge Node ID uniqueness (ADR-0006). Legacy code: [`acl/`](../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/acl/), demo [`CommandAclDemo.java`](../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/CommandAclDemo.java); current implementation: [Bifrost](https://github.com/yggdrasil-iiot/bifrost) (`acl/` and the runtime bridge code were later moved to the Heimdall daemon in Bifrost). *(Original Korean: [ADR-0011-command-authorization.md](ADR-0011-command-authorization.md))*

## Context

In the Sparkplug B specification, the NCMD (Node Command) topic has no built-in authorization control — as specified, NCMD is **wide open**. Any MQTT client that can publish to `spBv1.0/{group}/NCMD/{edge}` can issue commands, and a naive edge node's message handler executes whatever arrives or forwards it to physical controllers without validation, authentication, or authorization.

Extended to OT writeback (setpoint changes, etc.), this means any actor can write arbitrary or invalid control commands to equipment — a safety and governance hole that makes a strict command execution authorization scheme essential. This relates directly to upstream issue [eclipse-sparkplug/sparkplug#600](https://github.com/eclipse-sparkplug/sparkplug/issues/600) ("Add support for authorization to CMD messages"), where a spec-team comment asks how a Sparkplug Aware MQTT Server could play into it.

## Key Architectural Insight

The Sparkplug NCMD topic path (`spBv1.0/{group}/NCMD/{edge}`) carries **no individual command name**. Reboot, Rebirth, Setpoint, and all other commands share the single NCMD topic; specific command identity lives inside the payload metrics.

This leads to the following structural consequences:

- **Broker topic ACL limitation:** An MQTT broker-level topic ACL cannot inspect payload contents, so it is structurally incapable of per-command authorization — it can only control *node-level reachability* (whether a given client may command a given node at all), all-or-nothing.
- **Necessity of edge authorization:** Fine-grained per-command and per-value (parameter value range) authorization requires deserializing the payload and inspecting the metrics directly, which is available at the **edge node** (or in a broker that decodes Sparkplug payloads, i.e. a Sparkplug Aware server — at a cost).
- **Non-substitutability:** The two enforcement layers therefore cannot substitute for each other; they answer different questions.

```mermaid
flowchart TB
    PUB["Command publisher (any MQTT client)"]
    subgraph BRK["MQTT broker - sees the TOPIC only"]
        ACL["Topic ACL (node-level, all-or-nothing)"]
    end
    subgraph EDGE["Edge node - sees the PAYLOAD"]
        AUTH["CommandAuthorizer (allowlist + value range + type, deny-by-default)"]
        EXEC["execute (ALLOW only)"]
    end
    subgraph POL["Single policy source"]
        GATE["CI lint gate (fail-closed)"]
        P[("command-policy.json (deny-by-default)")]
        PROJ["BrokerAclProjector"]
    end
    PUB -->|"PUBLISH NCMD - topic carries no command name"| ACL
    ACL -->|"payload passes through - broker cannot inspect metrics"| AUTH
    AUTH -->|ALLOW| EXEC
    GATE -->|lint| P
    P --> PROJ
    PROJ -->|"projected ACL: identity to node"| ACL
    P -->|"loaded at edge: per-command / per-value"| AUTH
```

## Decision

We project a **single policy source** (`legacy/pre-bifrost/registry/command-policy.json` for the runnable copy, deny-by-default) onto two enforcement points plus one CI gate:

1. **Edge layer (payload inspection: command & value):**
   - `CommandAuthorizer` (pure logic) checks every received command *before* execution against the policy — command allowlist, allowed parameter numeric value range (inclusive min/max bounds), data type match, and target device match.
   - It enforces **first-match, deny-by-default (fail-closed)**: it denies a null or non-numeric value where a range is declared, a type mismatch, and values below min or above max. It never matches on `principal` (the `principal` fields in `command-policy.json` exist only to generate broker ACL entries).
   - `GuardedEdgeNode` forwards only commands that receive an explicit `ALLOW` decision in the NCMD handler to the actual equipment driver / execution path.
2. **Broker layer (identity-based node reachability):**
   - `BrokerAclProjector` (pure logic) translates the central policy into a portable broker-ACL artifact (principal identity → `PUBLISH` permission on NCMD topics; the policy's target wildcard `*` projects to MQTT's single-level wildcard `+`). *This is an artifact for broker configuration — not live enforcement in this PoC.*
3. **CI gate layer (pre-deployment validation):**
   - The `CommandPolicyGate` CLI (a sibling of `SchemaGate`) lints the policy shift-left for syntactic integrity and least-privilege rules (default must be deny, no duplicate rule IDs, no invalid or meaningless constraints, flags over-broad `*` wildcard grants), blocking deployment of defective policies. It returns `0` on pass, `1` on lint violations, and `2` on parse/IO errors, including unknown fields (the policy `ObjectMapper` rejects unknown properties) (**fail-closed** — an unreadable or malformed policy never passes).

## Extension: OPA/Rego + in-JVM WASM evaluation (context-conditional authorization)

This section records the pre-extraction design and verification. The lab no longer runs the retired `policy-wasm` CI job; current governance development lives in Bifrost, and the historical implementation is retained in the legacy module.

The `CommandAuthorizer` above only sees the request (command / target / value / type). It is **structurally** incapable of context-conditional authorization — such as allowing a command only during a specific work shift/time window ("is it currently day shift") or only in a specific equipment operating state ("what state is the equipment in right now") — because it is a pure allowlist matching only request fields. Once authorization needs to depend on context (a high-RPM setpoint allowed only on day shift; `SafeHold` allowed only from `Execute` state), the decision has to move to a rule-based engine.

- **Rego policy externalization:** Externalize the command-authorization *decision* to an OPA/Rego policy (`legacy/pre-bifrost/src/main/resources/opa/command_authz.rego`) that includes time-of-day (`context.hour`) and equipment state (`context.state`) in its input for dynamic authorization — a class of decision the request-only authorizer cannot express.
- **In-JVM WASM evaluation:** The Rego policy is compiled to WebAssembly (`opa build -t wasm`) and evaluated **in-process in the JVM via Chicory** (a pure-JVM WASM runtime) — no external OPA server, no network calls, achieving sub-millisecond latency. The committed `.wasm` keeps `mvn test` hermetic, the same CI-parity shape as `SchemaGate`.
- **Coexistence:** The hand-rolled `CommandAuthorizer` (request-only, context-blind) and `OpaCommandAuthorizer` coexist. `CommandAuthorizer` is kept unchanged as the path for existing NCMD-bridge consumers, while `OpaCommandAuthorizer` is the go-forward engine for richer, context-aware decisions.
- **Integrity (retired CI job):** Before extraction, a CI `policy-wasm` job rebuilt the `.wasm` from the `.rego` and failed on drift from the committed binary. That job is retired and no longer runs in this lab.
- **Roadmap (out of scope here):** Capability tokens / mTLS / pre-authorization, and wiring OPA into the edge enforcement point.

## Consequences

- **Defense-in-depth established:** Command authorization is actually enforced outside the protocol: one policy source projects consistently to edge runtime, broker configuration, and CI. Broker network reachability control and edge parameter-range validation complement each other to prevent malfunction and unauthorized control. The live demo proves the structural point: a value-range violation (`Rpm=99999` on the correct topic with the correct command name) **cannot be blocked by any broker topic ACL** and is denied at the edge.
- **Implementation limitations (PoC):** The broker ACL side is projection plus static validation only (no live RBAC wired up — actual enforcement is the broker's responsibility). Publisher **identity is the broker/MQTT-auth layer's responsibility**; the edge is principal-independent (no re-authentication, no cryptographic command signing — signing is production hardening). Note: the `principal` fields in `command-policy.json` exist **only** to generate broker ACL entries — the edge authorizer never matches on principal. Command audit goes to structured console logs only (a persistent distributed audit ledger evolves in the Bifrost layer). Single policy file, PoC scale. Discrete allowed-value sets (`oneOf`) are out of scope for v1 (numeric min/max suffices).
- **Governance alignment:** Same policy-as-code and fail-closed CLI shape as the data-contract gate (ADR-0007) — data-contract governance and command governance are isomorphic. The command permission matrix sits on top of the stable node identity guaranteed by ADR-0006.

## Links

> The command-authorization implementation moved to [Bifrost](https://github.com/yggdrasil-iiot/bifrost) on 2026-07-08 (`0b9b1ae`). The standalone [`legacy/pre-bifrost/`](../../legacy/pre-bifrost/) module is a copy of the pre-extraction demo code with its package renamed to `yggdrasil.sparkplug.legacy`.

- Code: bifrost [`core/acl/`](https://github.com/yggdrasil-iiot/bifrost/tree/main/core/src/main/java/yggdrasil/bifrost/core/acl) · legacy copy [`acl/`](../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/acl)
- Shell: legacy copy [`GuardedEdgeNode.java`](../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/GuardedEdgeNode.java) (edge enforcement now lives in bifrost [`heimdall/`](https://github.com/yggdrasil-iiot/bifrost/tree/main/heimdall))
- CI gate: bifrost [`gates/PolicyGate.java`](https://github.com/yggdrasil-iiot/bifrost/blob/main/gates/src/main/java/yggdrasil/bifrost/gates/PolicyGate.java) (renamed from `CommandPolicyGate`) · legacy copy [`CommandPolicyGate.java`](../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/acl/CommandPolicyGate.java)
- Demo: legacy copy [`CommandAclDemo.java`](../../legacy/pre-bifrost/src/main/java/yggdrasil/sparkplug/legacy/CommandAclDemo.java) — how to run it: [README › Running](../../README.md#running)
- Policy: [`legacy/pre-bifrost/registry/command-policy.json`](../../legacy/pre-bifrost/registry/command-policy.json)
- Related: ADR-0006 (edge-id uniqueness), ADR-0007 (schema gate), [namespace-standard §7](../namespace-standard.en.md)
