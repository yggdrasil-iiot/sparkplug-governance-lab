#!/usr/bin/env bash
# JSON bridge end-to-end gate: Muninn (persistent Sparkplug B session over Bifrost's OPC UA sim)
# -> HiveMQ CE with the Sparkplug Aware Extension -> JsonBridgeMain (governed profile).
# A plain MQTT subscriber records uns/v1/# and scripts/check-json-bridge-muninn.py judges it;
# scripts/check-json-bridge-muninn-selftest.py then shows that tampered copies of the record fail.
#
# Phases (contract docs/uns-json-bridge-contract.md §8 scenario numbers in brackets):
#   1 VERIFIED birth, LIVE values with Quality 192
#   2 Uncertain and Uncertain_LastUsableValue samples [2, 3]
#   3 Bad sample
#   4 bridge killed and restarted [13, 10]
#   5 Muninn killed: Will NDEATH [5]
#   6 Muninn restarted, bdSeq 0 again [14]
#   7 Muninn restarted with --inject-bogus Secret: Secret vanishes [19] (waits until it is cleared,
#     about 2 minutes on the node path, 1 minute on the device path); a new subscriber then
#     records what is retained
#   8 Muninn births definition B while the bridge allows only A [15]
#   9 bridge restarted allowing A and B, Muninn births A
#  10 Muninn births B: rollout without DIGEST_MISMATCH [16]
#
# With --device, Muninn runs with --hierarchy against the mapping release committed in
# ../muninn/src/test/resources/bifrost-mappings (override: MUNINN_MAPPINGS), so the members arrive
# as DBIRTH and DDATA of device synthetic-site:record-line-a instead of NDATA on the node. The same
# phases and checks then run on the device path (output under build/json-bridge-gate-device).
#
# Needs Docker, host ports 1883 and 48400 free, Python 3, and side-by-side checkouts:
#   ../muninn  (mvn install -> target/muninn.jar)
#   ../bifrost (mvn install -> sim/target/bifrost-sim.jar, heimdall/target/bifrost-heimdall.jar)
#   hivemq-extensions/hivemq-sparkplug-aware-extension (see hivemq-extensions/README.md)
# Each classpath can be overridden: MUNINN_CP, SIM_CP, HEIMDALL_CP, BRIDGE_CP; and AWARE_EXT,
# MUNINN_FIXTURE, MUNINN_MAPPINGS. Without BRIDGE_CP the script runs mvn compile and dependency:build-classpath.
# The broker and recorder images are pinned by digest (HIVEMQ_IMAGE, MOSQUITTO_IMAGE override them).
# The script stops only the processes and containers it started, and fails if a port is taken.
# logs/versions.txt records the commits, image digests and tool versions of the run; the broker,
# recorder, judge and selftest output stays in logs/ when a run fails.
#
#   bash scripts/run-json-bridge-muninn-gate.sh             # expect: [GATE] PASS ... exit 0
#   bash scripts/run-json-bridge-muninn-gate.sh --device    # expect: [GATE] PASS ... exit 0
set -euo pipefail  # grep reads docker logs to the end (no -q), so the pipe never fails on SIGPIPE
cd "$(dirname "$0")/.."

command -v cygpath >/dev/null 2>&1 || cygpath() { printf '%s\n' "${@: -1}"; }
if command -v cygpath >/dev/null 2>&1 && [ "$(uname -o 2>/dev/null)" = "Msys" ]; then SEP=';'; else SEP=':'; fi
win() { cygpath -m "$1"; }

case "${1:-}" in
  "") DEVICE="" ;;
  --device) DEVICE="synthetic-site:record-line-a" ;;
  *) echo "usage: $0 [--device]"; exit 2 ;;
esac
WORK="build/json-bridge-gate${DEVICE:+-device}"
LOG="$WORK/logs"
MUNINN_CP="${MUNINN_CP:-$(win "$(pwd)/../muninn/target/muninn.jar")}"
SIM_CP="${SIM_CP:-$(win "$(pwd)/../bifrost/sim/target/bifrost-sim.jar")}"
HEIMDALL_CP="${HEIMDALL_CP:-$(win "$(pwd)/../bifrost/heimdall/target/bifrost-heimdall.jar")}"
AWARE_EXT="${AWARE_EXT:-$(pwd)/hivemq-extensions/hivemq-sparkplug-aware-extension}"
MUNINN_FIXTURE="${MUNINN_FIXTURE:-../muninn/scripts/fixtures/Line1-Mixer-1.0.0.json}"
MUNINN_MAPPINGS="${MUNINN_MAPPINGS:-../muninn/src/test/resources/bifrost-mappings}"
# HiveMQ CE 2026.5 and eclipse-mosquitto 2, the images the gate last passed with
HIVEMQ_IMAGE="${HIVEMQ_IMAGE:-hivemq/hivemq-ce@sha256:bac6d4d1d815bffe4bc9a7fca8d06ea12b32d34f84ef2f1851ff4548560ee67b}"
MOSQUITTO_IMAGE="${MOSQUITTO_IMAGE:-eclipse-mosquitto@sha256:75d6662dee52c947dc9dd9c29f1d8d7ffef78ddaf38001caa09755681e8bbc98}"
BROKER_NAME="sgl-json-bridge-gate-hivemq"
WATCH_NAME="sgl-json-bridge-gate-watch"
EP="opc.tcp://localhost:48400"
NS_URI="urn:bifrost:opcua:sim"
MQ="tcp://localhost:1883"
GROUP="Line1"
EDGE="recipe-edge"
REF="Line1-Mixer"
BRIDGE_PID=""; MUNINN_PID=""; SIM_PID=""

fail() { echo "[GATE] FAIL: $*"; exit 1; }

stop_pid() {  # $1 = PID of a process this script started; a hard kill, like a crash
  local p="$1"
  [ -n "$p" ] || return 0
  if [ -r "/proc/$p/winpid" ] && command -v taskkill >/dev/null 2>&1; then
    taskkill //F //PID "$(cat "/proc/$p/winpid")" >/dev/null 2>&1 || true
  else
    kill -9 "$p" 2>/dev/null || true
  fi
  wait "$p" 2>/dev/null || true
}
stop_bridge() { stop_pid "$BRIDGE_PID"; BRIDGE_PID=""; }
stop_muninn() { stop_pid "$MUNINN_PID"; MUNINN_PID=""; }

cleanup() {
  stop_bridge; stop_muninn; stop_pid "$SIM_PID"; SIM_PID=""
  if [ -d "$LOG" ]; then
    docker logs "$BROKER_NAME" > "$LOG/broker.log" 2>&1 || true
    [ -s "$LOG/uns.log" ] || docker logs "$WATCH_NAME" > "$LOG/uns.log" 2>&1 || true
  fi
  docker rm -f "$BROKER_NAME" "$WATCH_NAME" >/dev/null 2>&1 || true
}

echo "[GATE] step 0: preflight"
for f in "$MUNINN_CP" "$SIM_CP" "$HEIMDALL_CP"; do
  [ -f "$f" ] || [ -d "$f" ] || case "$f" in *"$SEP"*) ;; *) fail "missing $f (build the sibling repository first)";; esac
done
[ -f "$AWARE_EXT/hivemq-extension.xml" ] || fail "missing the aware extension at $AWARE_EXT (see hivemq-extensions/README.md)"
[ -f "$MUNINN_FIXTURE" ] || fail "missing $MUNINN_FIXTURE"
HIER=()
if [ -n "$DEVICE" ]; then
  [ -f "$MUNINN_MAPPINGS/heads/hierarchy-line.json" ] || fail "missing the mapping release at $MUNINN_MAPPINGS"
  HIER=(--hierarchy "$(cd "$MUNINN_MAPPINGS" && win "$(pwd)")" hierarchy-line record-line-a)
fi
if [ -z "${BRIDGE_CP:-}" ]; then
  mvn -q compile
  mvn -q dependency:build-classpath -Dmdep.outputFile=target/gate-classpath.txt >/dev/null
  BRIDGE_CP="$(win "$(pwd)/target/classes")$SEP$(cat target/gate-classpath.txt)"
fi
docker rm -f "$BROKER_NAME" "$WATCH_NAME" >/dev/null 2>&1 || true  # leftovers of an earlier gate run
python - <<'EOF' || fail "port 1883 or 48400 is already in use; stop that process first"
import socket, sys
for port in (1883, 48400):
    with socket.socket() as s:
        s.settimeout(1)
        if s.connect_ex(('127.0.0.1', port)) == 0:
            print(f'[GATE] port {port} is in use'); sys.exit(1)
EOF
rm -rf "$WORK"; mkdir -p "$LOG" "$WORK/registry"
trap cleanup EXIT

echo "[GATE] step 1: registry pair for definitions A (1.0.0) and B (1.1.0), bridge profiles"
python - "$MUNINN_FIXTURE" "$WORK" <<'EOF'
import hashlib, json, os, sys
fixture, work = sys.argv[1], sys.argv[2]
a = open(fixture, 'rb').read()
b = a.replace(b'"version":"1.0.0"', b'"version":"1.1.0"').replace(b'"high":450.0', b'"high":500.0')
assert a != b, 'fixture changed shape: definition B would equal A'
manifests = []
for version, data in (('1.0.0', a), ('1.1.0', b)):
    d = os.path.join(work, 'registry', 'recipe', 'Line1-Mixer', version)
    os.makedirs(d)
    open(os.path.join(d, 'recipe-setpoints.yaml'), 'wb').write(data)
    sha = hashlib.sha256(data).hexdigest()
    json.dump({'ref': 'Line1-Mixer', 'version': version, 'defRef': f'Line1-Mixer-{version}.json', 'contentSha256': sha},
              open(os.path.join(d, 'manifest.json'), 'w'))
    manifests.append(f'registry/recipe/Line1-Mixer/{version}/manifest.json')
    open(os.path.join(work, f'sha-{version}.txt'), 'w').write(sha)
edge = lambda ms: {'edges': {'recipe-edge': {'profile': 'governed', 'manifests': ms}}}
json.dump(edge(manifests[:1]), open(os.path.join(work, 'profiles-a.json'), 'w'))
json.dump(edge(manifests), open(os.path.join(work, 'profiles-ab.json'), 'w'))
EOF
REG="$(win "$(pwd)/$WORK/registry")"

echo "[GATE] step 2: HiveMQ CE with the aware extension, recorder, OPC UA sim"
docker run -d --name "$BROKER_NAME" -p 1883:1883 -e HIVEMQ_ALLOW_ALL_CLIENTS=true \
  -v "$(win "$AWARE_EXT"):/opt/hivemq/extensions/hivemq-sparkplug-aware-extension" \
  "$HIVEMQ_IMAGE" >/dev/null || fail "broker did not start"
ok=0; for i in $(seq 1 60); do docker logs "$BROKER_NAME" 2>&1 | grep "Started HiveMQ" >/dev/null && { ok=1; break; }; sleep 1; done
[ "$ok" = 1 ] || fail "HiveMQ CE did not start"
docker logs "$BROKER_NAME" 2>&1 | grep 'Extension "Sparkplug Aware Extension" version .* started successfully' >/dev/null \
  || fail "the aware extension did not start"
docker run -d --name "$WATCH_NAME" --add-host=host.docker.internal:host-gateway "$MOSQUITTO_IMAGE" \
  mosquitto_sub -h host.docker.internal -q 1 -v -t 'uns/v1/#' -t 'gate/phase' -F '%I r=%r %t %p' >/dev/null || fail "recorder did not start"
sleep 2
java -cp "$SIM_CP" yggdrasil.bifrost.sim.SimMain > "$LOG/sim.log" 2>&1 & SIM_PID=$!
ok=0; for i in $(seq 1 30); do grep -q "OPC-UA sim listening" "$LOG/sim.log" 2>/dev/null && { ok=1; break; }; sleep 1; done
[ "$ok" = 1 ] || fail "OPC UA sim did not start"

rev() { git -C "$1" rev-parse HEAD 2>/dev/null || echo unknown; }
{
  echo "mode: ${DEVICE:+device }${DEVICE:-node}"
  echo "lab: $(rev .)"
  case "${MUNINN_CP}" in *muninn/target/muninn.jar) echo "muninn: $(rev ../muninn)";; *) echo "muninn: MUNINN_CP override";; esac
  case "${SIM_CP}" in *bifrost/sim/target/*) echo "bifrost: $(rev ../bifrost)";; *) echo "bifrost: SIM_CP override";; esac
  echo "broker image: $(docker image inspect --format '{{join .RepoDigests ", "}}' "$HIVEMQ_IMAGE")"
  echo "broker: $(docker logs "$BROKER_NAME" 2>&1 | grep -m1 -o 'HiveMQ version: [^ ]*')"
  echo "aware extension: $(docker logs "$BROKER_NAME" 2>&1 | grep -m1 -o 'Sparkplug Aware Extension" version [^ ]*')"
  echo "recorder image: $(docker image inspect --format '{{join .RepoDigests ", "}}' "$MOSQUITTO_IMAGE")"
  echo "java: $(java -version 2>&1 | head -1)"
  echo "python: $(python --version 2>&1)"
} > "$LOG/versions.txt"
sed 's/^/[GATE] /' "$LOG/versions.txt"

phase() { echo "[GATE] phase $1: $2"; docker exec "$WATCH_NAME" mosquitto_pub -h host.docker.internal -q 1 -t gate/phase -m "$1"; }
bridge() { java -cp "$BRIDGE_CP" yggdrasil.sparkplug.JsonBridgeMain "$MQ" "$GROUP" gate-bridge "$(win "$(pwd)/$WORK/$1")" >> "$LOG/bridge.log" 2>&1 & BRIDGE_PID=$!; }
# The recipe and the hierarchy fed here are unsigned (this gate proves the bridge, not signing), so Muninn is
# told to allow both by name and the run does not depend on Muninn's default. Needs Muninn ad2029b or later.
muninn() { java -cp "$MUNINN_CP" yggdrasil.muninn.MuninnMain feed "$REG" "$REF" "$1" "$EP" "$NS_URI" Line1/Mixer1 "$MQ" "$GROUP" "$EDGE" --session 1000 --allow-unsigned-recipe --allow-unsigned-hierarchy ${HIER[@]+"${HIER[@]}"} "${@:2}" >> "$LOG/muninn.log" 2>&1 & MUNINN_PID=$!; }
status() { OPCUA_URL="$EP" java -cp "$HEIMDALL_CP" yggdrasil.bifrost.heimdall.SimStatusWriter "ns=2;s=Sim/Line1/Mixer1.$1.StatusCode" "$2" >> "$LOG/status.log" 2>&1 || fail "status write $1=$2"; }
NODE_PATH="${DEVICE:-_node}"
secret_cleared() { docker logs "$WATCH_NAME" 2>&1 | grep -E "^[^ ]+ r=[01] uns/v1/$GROUP/$EDGE/$NODE_PATH/Secret ?$" >/dev/null; }
# Wait for an event in the record instead of a fixed time: JVM start and the Sparkplug session
# take a variable few seconds. A missing event is left for the judge to report.
UP='_status/state [{].*"online":true'
BRIDGE_UP='uns/v1/_bridge/gate-bridge [{]"v":1,"online":true[}]'
seen() { docker logs "$WATCH_NAME" 2>&1 | grep -cE "$1" || true; }
await() {  # $1 pattern, $2 count before the start, $3 what is awaited
  for i in $(seq 1 60); do [ "$(seen "$1")" -gt "$2" ] && return 0; sleep 1; done
  echo "[GATE] $3 did not appear within 60 s; the judge will report it"
}
bridge_up() { local n; n=$(seen "$BRIDGE_UP"); bridge "$1"; await "$BRIDGE_UP" "$n" "bridge online"; }
muninn_up() { local n; n=$(seen "$UP"); muninn "$@"; await "$UP" "$n" "Muninn birth"; }

phase 1 "governed bridge allowing A, Muninn births A${DEVICE:+ on device $DEVICE}"
bridge_up profiles-a.json
muninn_up 1.0.0; sleep 4
phase 2 "Rpm Uncertain (0x40000000), Temp Uncertain_LastUsableValue (0x40900000)"
status Rpm 1073741824; status Temp 1083179008; sleep 4
phase 3 "Running Bad (0x80000000)"
status Running 2147483648; sleep 4
status Rpm 0; status Temp 0; status Running 0; sleep 3
phase 4 "bridge killed, then restarted"
stop_bridge; sleep 3
bridge_up profiles-a.json; sleep 5
phase 5 "Muninn killed"
stop_muninn; sleep 4
phase 6 "Muninn restarted"
muninn_up 1.0.0; sleep 3
phase 7 "Muninn restarted with --inject-bogus Secret; waiting for the bridge to mark and clear Secret"
stop_muninn; sleep 2
muninn_up 1.0.0 --inject-bogus Secret
ok=0; for i in $(seq 1 200); do secret_cleared && { ok=1; break; }; sleep 1; done
[ "$ok" = 1 ] || echo "[GATE] Secret was not cleared within 200 s; the judge will report it"
sleep 2
docker exec "$WATCH_NAME" mosquitto_sub -h host.docker.internal -q 1 -t "uns/v1/$GROUP/$EDGE/#" --retained-only -W 3 \
  -F '%I r=%r %t %p' > "$LOG/retained-7.log" 2>/dev/null || true
phase 8 "Muninn births B while the bridge allows only A"
stop_muninn; sleep 2
muninn_up 1.1.0; sleep 3
phase 9 "bridge restarted allowing A and B, Muninn births A"
stop_muninn; stop_bridge; sleep 2
bridge_up profiles-ab.json; sleep 2
muninn_up 1.0.0; sleep 3
phase 10 "Muninn births B"
stop_muninn; sleep 2
muninn_up 1.1.0; sleep 3
phase 11 "end"
sleep 1
docker logs "$WATCH_NAME" > "$LOG/uns.log" 2>&1

echo "[GATE] step 3: judge the recorded UNS output, then tamper with it"
ARGS=("$LOG/uns.log" "$(cat "$WORK/sha-1.0.0.txt")" "$(cat "$WORK/sha-1.1.0.txt")" ${DEVICE:+"$DEVICE"} --retained-7 "$LOG/retained-7.log")
python scripts/check-json-bridge-muninn.py "${ARGS[@]}" > "$LOG/check.txt" 2>&1 && judged=0 || judged=$?
cat "$LOG/check.txt"
[ "$judged" = 0 ] || fail "UNS output did not match (log: $LOG/uns.log)"
python scripts/check-json-bridge-muninn-selftest.py "${ARGS[@]}" > "$LOG/selftest.txt" 2>&1 && tested=0 || tested=$?
cat "$LOG/selftest.txt"
[ "$tested" = 0 ] || fail "the judge did not catch every tampered record"
echo "[GATE] PASS run-json-bridge-muninn-gate.sh${DEVICE:+ --device}"
