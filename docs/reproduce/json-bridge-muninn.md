# JSON bridge with Muninn input — end-to-end gate

## What it shows

`scripts/run-json-bridge-muninn-gate.sh` runs the JSON bridge end to end against real Muninn input. Muninn (persistent Sparkplug B session, `--session 1000`) samples Bifrost's embedded OPC UA simulator (`Line1/Mixer1`) and publishes to HiveMQ CE with the Sparkplug Aware Extension, while the bridge runs as a separate process (`yggdrasil.sparkplug.JsonBridgeMain`) with a `governed` profile. A plain MQTT subscriber (`mosquitto_sub` in the `eclipse-mosquitto:2` container) records `uns/v1/#`, and `scripts/check-json-bridge-muninn.py` judges the record across 24 checks and prints one `PASS` or `FAIL` line per check; it also reads what a new subscriber receives after `Secret` is cleared in phase 7 (`logs/retained-7.log`, given with `--retained-7`). After the judge passes, `scripts/check-json-bridge-muninn-selftest.py` applies 11 tamperings to copies of the same record, one at a time, and requires the related check to fail: `Secret` cleared 5 s after it was marked, cleared with JSON `null` instead of an empty payload, `Secret` `LIVE` again after the clear, `Secret` still retained for a new subscriber, a value published under another edge, a `LIVE` value without a digest while B is refused, A not `VERIFIED` after the restart allowing A and B, B offline during the rollout, no value `LIVE` again after the bridge restart, the restarted bridge never ready, and the record judged as the other path (node vs device). The gate fails if any tampering passes.

By default, Muninn publishes member values as NDATA on the edge node, which the bridge maps under `_node`. With the optional `--device` argument, Muninn runs with `--hierarchy` against the mapping release committed in the Muninn repository at `../muninn/src/test/resources/bifrost-mappings` (Bifrost's synthetic plant; stream `hierarchy-line`, equipment `record-line-a`) and publishes the members as DBIRTH and DDATA of the Sparkplug device `synthetic-site:record-line-a` instead of NDATA on the node, leaving NBIRTH unchanged. `scripts/check-json-bridge-muninn.py` takes an optional fourth argument for the device ID (expecting `_node` when omitted), and the gate passes the device ID in `--device` mode; in both modes, the checker verifies that every value topic is under the expected device (or `_node`) and under no other device.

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
| 6 | Muninn is restarted | 14 | `bdSeq` is `0` again; bridge starts a new generation. |
| 7 | Muninn restarted with `--inject-bogus Secret` drops `Secret` | 19 | The bridge marks `Secret` `STALE` (`NOT_IN_BIRTH`) in its earlier generation 50–90 s after the new birth on the node path and 0–10 s after it on the device path, clears it with an empty retained message 50–90 s after the mark, and does not publish it again in the phase; a new subscriber then receives `Rpm`, `Temp`, and `Running` but not `Secret`; refreshed members are never marked. |
| 8 | Muninn births definition B while the bridge allows only A | 15 | `MISMATCH`, online, not ready; earlier values `STALE` (`DIGEST_MISMATCH`); no value of B published and no value `LIVE` after the mismatch. |
| 9–10 | Bridge is restarted allowing A and B; Muninn births A then B | 16 | A and then B are `VERIFIED`, online and ready, each in a new generation, with values `LIVE` in that generation; no `DIGEST_MISMATCH`. |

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

The `.github/workflows/json-bridge-gate.yml` workflow (`json-bridge-gate`) runs only on manual dispatch (`workflow_dispatch`); it does not run on pull requests or pushes because it needs Docker, sibling checkouts, and about 10 minutes. A weekly schedule was removed before it ever fired because Muninn and Bifrost change only when this project's own work changes them, and the broker image, recorder image, and Aware extension are pinned by digest or SHA-256, so a weekly run would mostly repeat the same check; the useful moment is right before a Muninn or Bifrost change is merged. Optional dispatch inputs `muninn_ref` (default `master`) and `bifrost_ref` (default `main`) select the Muninn and Bifrost branch, tag, or commit to check out: before merging a change to Muninn or Bifrost, push its branch, dispatch the gate with that branch as `muninn_ref` or `bifrost_ref` (for example `gh workflow run json-bridge-gate.yml -f muninn_ref=<branch>`), and merge only if it passes. After every non-cancelled gate run (passed or failed), a second `report` job runs only when the `report_failure` boolean input (default off) is set. On a failed run, it comments on an open issue titled `json-bridge-gate: run failed` if one exists, or opens a new one with that title, including the event, the branch, the Muninn and Bifrost refs, a link to the run, and a pointer to the run's `json-bridge-gate-logs` artifact. On a passed run, if an open issue with that title exists, it closes the issue with a comment giving the event, the branch, the Muninn and Bifrost refs, and a link to the run; otherwise it does nothing. Only the `report` job gets `issues: write` permission while the gate job stays read-only.

Each run:

- Checks out the lab, `yggdrasil-iiot/muninn`, and `yggdrasil-iiot/bifrost` side by side.
- Builds `muninn.jar` and Bifrost's `sim` and `heimdall` jars with Maven (tests skipped).
- Downloads the HiveMQ Sparkplug Aware Extension 4.33.4 release zip from its GitHub release (Apache-2.0), checks it against a pinned SHA-256, and unpacks it into `hivemq-extensions/` (not committed).
- Runs `scripts/run-json-bridge-muninn-gate.sh` and then `scripts/run-json-bridge-muninn-gate.sh --device` without `BRIDGE_CP`, so the script builds the bridge with its own `mvn` path.
- Uploads `build/json-bridge-gate/logs` and `build/json-bridge-gate-device/logs` as the `json-bridge-gate-logs` artifact, also when a step fails.
- Uses actions pinned to commit SHAs and runs the three checkouts with `persist-credentials: false`.
- Runs the device-path gate even when the node-path gate fails, once the inputs are in place, and includes `versions.txt`, `check.txt`, `selftest.txt`, and the broker log in the uploaded logs.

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
- Bifrost's provenance publisher is still not exercised for the recipe registry (the gate builds the registry pair itself); the mapping release used for `--hierarchy` is the fixture committed in Muninn.
