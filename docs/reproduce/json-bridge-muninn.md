# JSON bridge with Muninn input — end-to-end gate

## What it shows

`scripts/run-json-bridge-muninn-gate.sh` runs the JSON bridge end to end against real Muninn input. Muninn (persistent Sparkplug B session, `--session 1000`) samples Bifrost's embedded OPC UA simulator (`Line1/Mixer1`) and publishes to HiveMQ CE with the Sparkplug Aware Extension, while the bridge runs as a separate process (`yggdrasil.sparkplug.JsonBridgeMain`) with a `governed` profile. A plain MQTT subscriber (`mosquitto_sub` in the `eclipse-mosquitto:2` container) records `uns/v1/#`, and `scripts/check-json-bridge-muninn.py` judges the record across 24 checks and prints one `PASS` or `FAIL` line per check; it also reads what a new subscriber receives after `Secret` is cleared in phase 7 (`logs/retained-7.log`, given with `--retained-7`). After the judge passes, `scripts/check-json-bridge-muninn-selftest.py` applies 11 tamperings to copies of the same record, one at a time, and requires the related check to fail: `Secret` cleared 5 s after it was marked, cleared with JSON `null` instead of an empty payload, `Secret` `LIVE` again after the clear, `Secret` still retained for a new subscriber, a value published under another edge, a `LIVE` value without a digest while B is refused, A not `VERIFIED` after the restart allowing A and B, B offline during the rollout, no value `LIVE` again after the bridge restart, the restarted bridge never ready, and the record judged as the other path (node vs device). The gate fails if any tampering passes.

By default, Muninn publishes member values as NDATA on the edge node, which the bridge maps under `_node`. With the optional `--device` argument, Muninn runs with `--hierarchy` against a signed release of Bifrost's synthetic plant (stream `hierarchy-line`, equipment `record-line-a`) that the gate publishes in its work directory (see "Signed path" below; the `--unsigned-exception` run uses the release committed in the Muninn repository at `../muninn/src/test/resources/bifrost-mappings` instead) and publishes the members as DBIRTH and DDATA of the Sparkplug device `synthetic-site:record-line-a` instead of NDATA on the node, leaving NBIRTH unchanged. `scripts/check-json-bridge-muninn.py` takes an optional fourth argument for the device ID (expecting `_node` when omitted), and the gate passes the device ID in `--device` mode; in both modes, the checker verifies that every value topic is under the expected device (or `_node`) and under no other device.

## Signed path, controls and session recovery

The gate is signed by default (plan items SP-01 and SP-02). In order, recorded in `logs/order.txt`:

1. The mode's work directory (`build/json-bridge-gate`, `build/json-bridge-gate-device`) is emptied once, before anything else, and not again until the run ends.
2. Definitions A (`Line1-Mixer` `1.0.0`, Muninn's fixture) and B (`1.1.0`, the same bytes with another `Temp` range) are committed byte for byte to a throwaway git repository and published signed with Bifrost's CLI (`identity keygen recipe-publisher`, `provenance publish --by --by-key`) into `REG=$WORK/registry`, with its trust anchor and a publish grant under `registry/identity/`. With `--device`, Bifrost's `equipment-hierarchy` fixture is approved and published (`mapping approve`, `mapping publish` with proposer and approver keys) into `$WORK/signed-mappings`; Bifrost writes the release under `signed-mappings/mappings/`, which is the directory Muninn's `--hierarchy` reads (keys and policy come from its parent). The private keys are deleted right after publishing.
3. Before any Muninn start, the gate checks both recipes (body bytes equal to the source, `contentSha256`, and `provenance verify-attestation` for the attestation, publisher key and publish grant) and, with `--device`, the hierarchy (head → `release.json` → payload hash chain, `record-line-a` resolved to `synthetic-site:record-line-a`, `mapping verify-attestation` for the approval and `mapping verify-head` for the head signature). `logs/verification.txt` records recipes 2/2 and, with `--device`, hierarchy 1/1. A missing required file ends the run `BLOCKED` (exit 3) and a failed verification `FAIL` (exit 1), both before Muninn starts. Only the verified mapping directory goes into `--hierarchy`; the node path gets no hierarchy argument.
4. The path and SHA-256 of every file Muninn reads (`logs/verified-files.sha256`) are recorded after the verification and compared again before every Muninn start (the first comparison is kept as `logs/prestart-1.sha256`); a lost, changed or added file, or an argument path other than the verified one, fails the run before that start.
5. Muninn runs without `--allow-unsigned-recipe` and `--allow-unsigned-hierarchy`, and the gate requires Muninn's own log lines `Line1-Mixer@1.0.0 attested by recipe-publisher` and, with `--device`, `approval approval-line-a attested; head version 1 attested by proposer and approver`. The bridge profiles reference the manifests of the same registry.

A second recorder writes the Sparkplug input (`spBv1.0/#`, payloads in hex) to `logs/spb.log`, and `scripts/check-json-bridge-fields.py` compares every `LIVE` value message that carries a `seq` with the Sparkplug sample it came from: value and datatype, `sourceTime` and `serverTime`, `quality` and `uaStatusCode`, `missing_reason` (Q-wire v1; v0 input has none, so it must be absent from the output), `generation`, `seq` and `definitionSha256`, plus every `_status` `bdSeq` against its generation's NBIRTH, and that value messages carry only contract v1 fields. A metadata field the input does not carry must be absent from the output; the judge prints a `MISSING` line for it (and for fields the v1 value message has no place for: payload send time, `bdSeq`, OPC UA picoseconds) and fails if the bridge made one up. It also requires NBIRTH and NDATA, or with `--device` NBIRTH, DBIRTH and DDATA, in phase 1, the first start from the empty work directory.

Phases 11–14 test session recovery: Muninn restarts with `--primary-host gate-host` and births on the host's retained `online` STATE (bdSeq n); the host goes offline, so Muninn publishes NDEATH with bdSeq n and reconnects with bdSeq n+1 without a birth (a new subscriber then gets every member `STALE` (`NDEATH`), `logs/retained-12.log`); the host comes back and Muninn births with bdSeq n+1; then the gate reads n from the bridge's status and publishes a late NDEATH with bdSeq n, the session just before. The judge requires every member to stay `STALE` until its first sample of the new generation, no `LIVE` value of an earlier generation after the NDEATH, the late NDEATH on the broker, and after it no offline status, no `STALE` value and `bdSeq` n+1 (`logs/retained-14.log`). Its `--selftest` applies 15 tamperings plus the other-path judgement and fails the gate if one goes unnoticed. `JsonBridgeSessionRecoveryTest` checks the same sequence on `JsonBridgeCore` alone, on the node path and on a device.

`--control <name>` runs a negative control on the signed path; it passes (exit 0) only when the expected refusal happens with 0 Muninn starts (`logs/outcome.txt` has `muninnStarts`): `bad-signature` and, with `--device`, `bad-hierarchy-signature` end in `FAIL` at the verification; `missing-path` and `missing-hierarchy-path` (`--device`) in `BLOCKED`; `head-changed` (the head changed after the verification) and `arg-path-changed` (`--hierarchy` pointed at a byte-identical copy) (`--device`) in `FAIL` at the pre-start comparison. `--prepare-only` stops after the verification and one pre-start comparison and needs only the Bifrost gates jar (no Docker); its `PREPARED` line is not a gate pass.

`--unsigned-exception` keeps the earlier unsigned run apart: the gate writes the registry pair itself, `--device` uses the release committed in Muninn (override `MUNINN_MAPPINGS`, which the signed path refuses), Muninn gets both allow flags, the output goes to `build/json-bridge-gate[-device]-unsigned`, and the `PASS` line says it is not a signed result.

## Prerequisites

- Docker
- Host ports `1883` and `48400` free
- Python 3
- `../muninn` built with `mvn install`
- `../bifrost` built with `mvn install` (`sim` and `heimdall` jars)
- HiveMQ Sparkplug Aware Extension unpacked under `hivemq-extensions/` as described in `hivemq-extensions/README.md`

Classpaths can be overridden with `MUNINN_CP`, `SIM_CP`, `HEIMDALL_CP`, and `BRIDGE_CP`. `AWARE_EXT`, `MUNINN_FIXTURE`, and `MUNINN_MAPPINGS` override the extension directory, the Muninn fixture path, and the mapping release directory used in `--device` mode. Without `BRIDGE_CP`, the script runs `mvn compile` and `mvn dependency:build-classpath`.

## Run

From the lab root:

```bash
bash scripts/run-json-bridge-muninn-gate.sh
```

To run the device path (`--hierarchy`, DBIRTH/DDATA):

```bash
bash scripts/run-json-bridge-muninn-gate.sh --device
```

Expect `[GATE] PASS ... --device` and exit `0`. The plain run writes under `build/json-bridge-gate`; the `--device` run writes under `build/json-bridge-gate-device`.

A node-path run takes about 4 minutes, mostly waiting twice for the bridge's default 60 s vanish timeout (once before `Secret` is marked and once before it is cleared); a `--device` run waits once because the new `DBIRTH` marks `Secret` immediately.

How the script runs:
- The broker and recorder images are pinned by digest (HiveMQ CE 2026.5 and `eclipse-mosquitto` 2); `HIVEMQ_IMAGE` and `MOSQUITTO_IMAGE` override them.
- The script stops only the processes and containers it started, and fails at preflight if port `1883` or `48400` is taken instead of stopping whatever holds it.
- Instead of fixed sleeps, it waits for the events in the record (the bridge's `online:true`, a new birth status, and `Secret` cleared), each with a cap.
- `logs/versions.txt` records the lab, Muninn, and Bifrost commits (or that a classpath override was used), the image digests, the HiveMQ and extension versions, and the Java and Python versions.
- The broker log, recorder log, judge output (`check.txt`), and selftest output (`selftest.txt`) stay in `logs/` also when a run fails.

Notes on the processes and fixtures the gate sets up:

- `yggdrasil.sparkplug.JsonBridgeMain` takes `[--window-messages=<n>] [--window-millis=<n>] [--vanish-millis=<n>] [--recovery-millis=<n>] [--quarantine] <broker> <group> <bridgeId> [<profiles.json>]`, with options in any position; the gate passes no options, so it runs with the defaults (reorder window 16 messages / 500 ms, 60 s vanish wait, 30 s recovery wait, quarantine off). Without a profiles file, every edge runs as `generic`. It exits `2` on a usage error or an unreadable configuration.
- The gate builds its own registry pair in the layout Muninn verifies, without running Bifrost's provenance publisher: definition A copies Muninn's fixture `Line1-Mixer-1.0.0.json` as `recipe/Line1-Mixer/1.0.0/recipe-setpoints.yaml` with a `manifest.json` holding its SHA-256; definition B uses the same bytes with version `1.1.0` and a different `Temp` range.
- `Bad`, `Uncertain`, and `Uncertain_LastUsableValue` samples come from Bifrost's `SimStatusWriter`, which writes the simulator's `Sim/<member>.StatusCode` control.

## Phases

Each phase exercises the contract §8 scenario listed below:

| Phase | What happens | Scenario | Expected |
| --- | --- | --- | --- |
| 1 | Governed birth of definition A | — | Birth is `VERIFIED`; values are `LIVE` with quality `192`. |
| 2 | `SimStatusWriter` writes `Uncertain` to `Rpm` and `Uncertain_LastUsableValue` to `Temp` | 2, 3 | `Uncertain` `Rpm` keeps quality `192` with `uaStatusCode` `0x40000000` (scenario 2); `Uncertain_LastUsableValue` `Temp` has quality `500` (scenario 3). |
| 3 | `SimStatusWriter` writes `Bad` to `Running` | — | `Bad` `Running` has quality `0`. |
| 4 | Bridge is killed, then restarted | 13, 10 | Broker publishes the bridge's Will `online:false` (scenario 13); the restarted bridge reports A `VERIFIED`, online and ready in the same generation from the certificate, republishes values `STALE` (`BRIDGE_RESTART`), and the next DATA brings them back to `LIVE` in the same generation (scenario 10). |
| 5 | Muninn is killed | 5 | Broker publishes Will NDEATH; values become `STALE` (`NDEATH`). |
| 6 | Muninn is restarted | 14 | `bdSeq` is `1`, the next value from the session store; bridge starts a new generation. |
| 7 | Muninn restarted with `--inject-bogus Secret` drops `Secret` | 19 | The bridge marks `Secret` `STALE` (`NOT_IN_BIRTH`) in its earlier generation 50–90 s after the new birth on the node path and 0–10 s after it on the device path, clears it with an empty retained message 50–90 s after the mark, and does not publish it again in the phase; a new subscriber then receives `Rpm`, `Temp`, and `Running` but not `Secret`; refreshed members are never marked. |
| 8 | Muninn births definition B while the bridge allows only A | 15 | `MISMATCH`, online, not ready; earlier values `STALE` (`DIGEST_MISMATCH`); no value of B published and no value `LIVE` after the mismatch. |
| 9–10 | Bridge is restarted allowing A and B; Muninn births A then B | 16 | A and then B are `VERIFIED`, online and ready, each in a new generation, with values `LIVE` in that generation; no `DIGEST_MISMATCH`. |
| 11–14 | Muninn with `--primary-host`: birth (bdSeq n), host offline (NDEATH, reconnect with bdSeq n+1), host online (new NBIRTH), late NDEATH with bdSeq n | — | Judged by `scripts/check-json-bridge-fields.py` (see "Signed path, controls and session recovery"): values `STALE` until the new session's first sample, the late NDEATH ignored. |

`--device` runs the same 10 phases and 24 checks on the device path (DBIRTH/DDATA). Phase 7 differs in timing: Muninn filters the non-conformant `Secret` sample out before the DBIRTH, so the new DBIRTH leaves `Secret` out and the bridge marks it `STALE` (`NOT_IN_BIRTH`) as soon as that DBIRTH arrives, not after the 60 s timeout; it still clears it 60 s later.

Every `_status` message reported `seqGaps`, `rejectedSamples`, and `notInBirth` as `0`.

## Result (2026-12-14)

On 2026-12-14, the hardened gate passed locally on Windows with Docker Desktop across two node-path runs and one device-path run, each passing 24 of 24 checks and catching 11 of 11 tamperings. In the device run, `Secret` was marked 17 s after phase 7 began, at the `DBIRTH`, and cleared 60 s later. The latest node and device outputs are recorded in `docs/reproduce/outputs/run-json-bridge-muninn-gate.log` and `docs/reproduce/outputs/run-json-bridge-muninn-gate-device.log`. These local runs used the classpath overrides (Maven is not installed on that machine); `versions.txt` records this.

Problems found while hardening:
- The earlier fixed 6 s wait after restarting Muninn in phase 6 was too short once: the birth arrived 8 s after the restart, during phase 7, and 8 checks failed; the script now waits for the birth.
- With `set -o pipefail`, `docker logs ... | grep -q` could fail when `grep -q` exited at the first match and `docker logs` received `SIGPIPE`; this caused one device run to fail at the extension check although the broker log showed the extension had started, and the script now lets `grep` read to the end.

### Earlier runs (2026-12-13)

On 2026-12-13, the previous 19-check judge passed in one node-path run and two device-path runs locally and in two GitHub Actions runs; that judge did not check timing, the full topic set, or generations in phases 9–10.

In the `--device` runs:

- Value topics were `uns/v1/Line1/recipe-edge/synthetic-site:record-line-a/<member>`, keeping the `:` in the device ID as is.
- The first value of each member carried `seq` `1`, showing that it came from the DBIRTH.
- In phase 4, the restarted bridge restored the retained topics and the next DDATA brought every value back to `LIVE` in the same generation.
- In phase 7 (scenario 19), Muninn filtered the non-conformant `Secret` sample out before the DBIRTH, so the new DBIRTH left `Secret` out; the bridge marked `Secret` `STALE` (`NOT_IN_BIRTH`) in its earlier generation when that DBIRTH arrived and cleared it 60 s later.

Tamper checks on the recorded device log behaved as expected: moving one `Rpm` value to device `record-line-b` failed only the topic-device check; changing `NOT_IN_BIRTH` to `NDEATH` failed only the scenario 19 check; judging the device log as if it were a node run failed 11 checks.

In the first gate's initial run (18 checks), `scripts/check-json-bridge-muninn.py` had a bug in the counters check (it looked for the counters at the top level of `_status`). After fixing the checker, the first run's recorded capture also passed, and modifying `NOT_IN_BIRTH`, quality `500`, `BRIDGE_RESTART`, or `MISMATCH` in a recorded log caused the checker to fail.

Because Maven was not installed on the test machine, these runs compiled Muninn, the simulator, `SimStatusWriter`, and the bridge with `javac` from the same sources against the local Maven cache and passed them in via the classpath overrides (`MUNINN_CP`, `SIM_CP`, `HEIMDALL_CP`, `BRIDGE_CP`). These local runs on Windows with Docker Desktop did not use the script's `mvn` build path. The GitHub Actions run below did, on Linux.

## In GitHub Actions

The `.github/workflows/json-bridge-gate.yml` workflow (`json-bridge-gate`) runs only on manual dispatch (`workflow_dispatch`); it does not run on pull requests or pushes because it needs Docker, sibling checkouts, and about 30 minutes (four full gate runs plus the controls). A weekly schedule was removed before it ever fired because Muninn and Bifrost change only when this project's own work changes them, and the broker image, recorder image, and Aware extension are pinned by digest or SHA-256, so a weekly run would mostly repeat the same check; the useful moment is right before a Muninn or Bifrost change is merged. Optional dispatch inputs `muninn_ref` (default `master`) and `bifrost_ref` (default `main`) select the Muninn and Bifrost branch, tag, or commit to check out: before merging a change to Muninn or Bifrost, push its branch, dispatch the gate with that branch as `muninn_ref` or `bifrost_ref` (for example `gh workflow run json-bridge-gate.yml -f muninn_ref=<branch>`), and merge only if it passes. After every non-cancelled gate run (passed or failed), a second `report` job runs only when the `report_failure` boolean input (default off) is set. On a failed run, it comments on an open issue titled `json-bridge-gate: run failed` if one exists, or opens a new one with that title, including the event, the branch, the Muninn and Bifrost refs, a link to the run, and a pointer to the run's `json-bridge-gate-logs` artifact. On a passed run, if an open issue with that title exists, it closes the issue with a comment giving the event, the branch, the Muninn and Bifrost refs, and a link to the run; otherwise it does nothing. Only the `report` job gets `issues: write` permission while the gate job stays read-only.

Each run:

- Checks out the lab, `yggdrasil-iiot/muninn`, and `yggdrasil-iiot/bifrost` side by side.
- Builds `muninn.jar` and Bifrost's `sim`, `heimdall` and `gates` jars with Maven (tests skipped).
- Downloads the HiveMQ Sparkplug Aware Extension 4.33.16 release zip from its GitHub release (Apache-2.0), checks it against a pinned SHA-256, and unpacks it into `hivemq-extensions/` (not committed).
- Runs `scripts/run-json-bridge-muninn-gate.sh` and then `scripts/run-json-bridge-muninn-gate.sh --device` (both signed) without `BRIDGE_CP`, so the script builds the bridge with its own `mvn` path; then the six negative controls (`bad-signature`, `missing-path`, and with `--device` `head-changed`, `arg-path-changed`, `bad-hierarchy-signature`, `missing-hierarchy-path`) in one step; then the `--unsigned-exception` run on both paths as two separate steps, whose result is not a signed result.
- Uploads every `build/json-bridge-gate*/logs` directory as the `json-bridge-gate-logs` artifact, also when a step fails.
- Uses actions pinned to commit SHAs and runs the three checkouts with `persist-credentials: false`.
- Runs each later step even when an earlier gate fails, once the inputs are in place, and includes `versions.txt`, `order.txt`, `verification.txt`, `outcome.txt`, `check.txt`, `selftest.txt`, `fields.txt`, `fields-selftest.txt`, and the broker log in the uploaded logs.

Start it from the Actions tab or with the GitHub CLI:

```bash
gh workflow run json-bridge-gate.yml
# optionally select specific refs:
gh workflow run json-bridge-gate.yml -f muninn_ref=<ref> -f bifrost_ref=<ref>
```

In a trial run on 2026-12-13 from the branch before merge on `ubuntu-latest`, the extension checksum matched and both gates passed all 19 checks. The whole job took about 9 minutes (about 4 minutes per gate). After the merge, `workflow_dispatch` run `49127109111` on `main` at commit `1fdc1d3` (2026-12-13) also passed both gates with 19 of 19 checks. On 2026-12-14, the `json-bridge-gate` workflow dispatched on the hardening branch before merge at commit `14ef5b7` (run `49142898780`, `ubuntu-latest`) built Muninn at `ef2e686` and Bifrost at `b43dcde` with Maven. Both gates passed 24 of 24 checks with 11 of 11 tamperings caught; the job took about 7 minutes.

## What it does not cover

- Contract §8 scenarios 1, 6, 18, and 20 stay covered by the synthetic publisher in unit tests, because Muninn cannot produce their inputs with or without `--hierarchy`:
  - Scenario 1 needs two devices on one edge; one Muninn process publishes one device, and two Muninn processes on one edge clash on the client ID.
  - Scenario 6 needs DATA after NDEATH and before the next NBIRTH; Muninn publishes NDEATH and disconnects.
  - Scenario 18 needs samples without `Quality`; Muninn always attaches `Quality` and `ua_statuscode`.
  - Scenario 20 needs DDEATH; Muninn never sends DDEATH.
- Only the `--unsigned-exception` run builds the registry pair itself and uses the mapping release committed in Muninn; the signed path publishes both with Bifrost's CLI.
