# JSON bridge with Muninn input — end-to-end gate

## What it shows

`scripts/run-json-bridge-muninn-gate.sh` runs the JSON bridge end to end against real Muninn input. Muninn (persistent Sparkplug B session, `--session 1000`) samples Bifrost's embedded OPC UA simulator (`Line1/Mixer1`) and publishes to HiveMQ CE with the Sparkplug Aware Extension, while the bridge runs as a separate process (`yggdrasil.sparkplug.JsonBridgeMain`) with a `governed` profile. A plain MQTT subscriber (`mosquitto_sub` in the `eclipse-mosquitto:2` container) records `uns/v1/#`, and `scripts/check-json-bridge-muninn.py` judges the recorded output and prints one `PASS` or `FAIL` line per check.

## Prerequisites

- Docker
- Host ports `1883` and `48400` free
- Python 3
- `../muninn` built with `mvn install`
- `../bifrost` built with `mvn install` (`sim` and `heimdall` jars)
- HiveMQ Sparkplug Aware Extension unpacked under `hivemq-extensions/` as described in `hivemq-extensions/README.md`

Classpaths can be overridden with `MUNINN_CP`, `SIM_CP`, `HEIMDALL_CP`, and `BRIDGE_CP`. `AWARE_EXT` and `MUNINN_FIXTURE` override the extension directory and the Muninn fixture path. Without `BRIDGE_CP`, the script runs `mvn compile` and `mvn dependency:build-classpath`.

## Run

From the lab root:

```bash
bash scripts/run-json-bridge-muninn-gate.sh
```

A full run takes about 4 minutes, mostly spent waiting twice for the bridge's default 60 s vanish timeout.

Notes on the processes and fixtures the gate sets up:

- `yggdrasil.sparkplug.JsonBridgeMain` takes `<broker> <group> <bridgeId> [<profiles.json>]`. Without a profiles file, every edge runs as `generic`. It exits `2` on a usage error or an unreadable configuration.
- The gate builds its own registry pair in the layout Muninn verifies, without running Bifrost's provenance publisher: definition A copies Muninn's fixture `Line1-Mixer-1.0.0.json` as `recipe/Line1-Mixer/1.0.0/recipe-setpoints.yaml` with a `manifest.json` holding its SHA-256; definition B uses the same bytes with version `1.1.0` and a different `Temp` range.
- `Bad`, `Uncertain`, and `Uncertain_LastUsableValue` samples come from Bifrost's `SimStatusWriter`, which writes the simulator's `Sim/<member>.StatusCode` control.

## Phases

Each phase exercises the contract §8 scenario listed below:

| Phase | What happens | Scenario | Expected |
| --- | --- | --- | --- |
| 1 | Governed birth of definition A | — | Birth is `VERIFIED`; values are `LIVE` with quality `192`. |
| 2 | `SimStatusWriter` writes `Uncertain` to `Rpm` and `Uncertain_LastUsableValue` to `Temp` | 2, 3 | `Uncertain` `Rpm` keeps quality `192` with `uaStatusCode` `0x40000000` (scenario 2); `Uncertain_LastUsableValue` `Temp` has quality `500` (scenario 3). |
| 3 | `SimStatusWriter` writes `Bad` to `Running` | — | `Bad` `Running` has quality `0`. |
| 4 | Bridge is killed, then restarted | 13, 10 | Broker publishes the bridge's Will `online:false` (scenario 13); restarted bridge republishes values `STALE` (`BRIDGE_RESTART`), and the next DATA brings them back to `LIVE` in the same generation (scenario 10). |
| 5 | Muninn is killed | 5 | Broker publishes Will NDEATH; values become `STALE` (`NDEATH`). |
| 6 | Muninn is restarted | 14 | `bdSeq` is `0` again; bridge starts a new generation. |
| 7 | Muninn restarted with `--inject-bogus Secret` drops `Secret` | 19 | Bridge marks `Secret` `STALE` (`NOT_IN_BIRTH`) in its earlier generation after 60 s and clears it with an empty retained message 60 s later; refreshed members are never marked. |
| 8 | Muninn births definition B while the bridge allows only A | 15 | `MISMATCH`, not ready, earlier values `STALE` (`DIGEST_MISMATCH`), no value of B published. |
| 9–10 | Bridge is restarted allowing A and B; Muninn births A then B | 16 | `VERIFIED` for both A and B; no `DIGEST_MISMATCH`. |

Every `_status` message reported `seqGaps`, `rejectedSamples`, and `notInBirth` as `0`.

## Result (2026-12-13) and how the run was built

Two complete runs were executed on 2026-12-13. The second run passed all 18 checks; its output is recorded in [`docs/reproduce/outputs/run-json-bridge-muninn-gate.log`](outputs/run-json-bridge-muninn-gate.log).

In the first run, `scripts/check-json-bridge-muninn.py` had a bug in the counters check (it looked for the counters at the top level of `_status`). After fixing the checker, the first run's recorded capture also passed. As a tamper check, modifying `NOT_IN_BIRTH`, quality `500`, `BRIDGE_RESTART`, or `MISMATCH` in a recorded log caused the checker to fail.

Because Maven was not installed on the test machine, these runs compiled Muninn, the simulator, `SimStatusWriter`, and the bridge with `javac` from the same sources against the local Maven cache and passed them in via the classpath overrides (`MUNINN_CP`, `SIM_CP`, `HEIMDALL_CP`, `BRIDGE_CP`). The script's `mvn` build path was not run.

## What it does not cover

- Contract §8 scenario 18 (`generic` publisher) and the device-related scenarios (1, 6, 20) stay with synthetic input, because one edge cannot run two Muninn instances (client ID clash) and the gate runs Muninn without `--hierarchy`.
- Bifrost's provenance publisher is not exercised; the gate builds the registry pair itself.
