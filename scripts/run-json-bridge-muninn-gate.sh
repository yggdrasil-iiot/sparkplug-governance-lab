#!/usr/bin/env bash
# JSON bridge end-to-end gate: Muninn (persistent Sparkplug B session over Bifrost's OPC UA sim)
# -> HiveMQ CE with the Sparkplug Aware Extension -> JsonBridgeMain (governed profile).
# A plain MQTT subscriber records uns/v1/# and scripts/check-json-bridge-muninn.py judges it.
#
# Phases (contract docs/uns-json-bridge-contract.md §8 scenario numbers in brackets):
#   1 VERIFIED birth, LIVE values with Quality 192
#   2 Uncertain and Uncertain_LastUsableValue samples [2, 3]
#   3 Bad sample
#   4 bridge killed and restarted [13, 10]
#   5 Muninn killed: Will NDEATH [5]
#   6 Muninn restarted, bdSeq 0 again [14]
#   7 Muninn restarted with --inject-bogus Secret: Secret vanishes [19] (waits about 2 minutes)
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
#
#   bash scripts/run-json-bridge-muninn-gate.sh             # expect: [GATE] PASS ... exit 0
#   bash scripts/run-json-bridge-muninn-gate.sh --device    # expect: [GATE] PASS ... exit 0
set -euo pipefail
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
BROKER_NAME="sgl-json-bridge-gate-hivemq"
WATCH_NAME="sgl-json-bridge-gate-watch"
EP="opc.tcp://localhost:48400"
NS_URI="urn:bifrost:opcua:sim"
MQ="tcp://localhost:1883"
GROUP="Line1"
EDGE="recipe-edge"
REF="Line1-Mixer"

fail() { echo "[GATE] FAIL: $*"; exit 1; }

stop_main() {  # $1 = main class
  { jps -l 2>/dev/null | grep -F "$1" || true; } | awk '{print $1}' | while read -r p; do
    if command -v taskkill >/dev/null 2>&1; then taskkill //F //PID "$p" >/dev/null 2>&1 || true; else kill -9 "$p" 2>/dev/null || true; fi
  done
}

cleanup() {
  stop_main yggdrasil.sparkplug.JsonBridgeMain
  stop_main yggdrasil.muninn.MuninnMain
  stop_main yggdrasil.bifrost.sim.SimMain
  docker rm -f "$BROKER_NAME" "$WATCH_NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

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
cleanup
rm -rf "$WORK"; mkdir -p "$LOG" "$WORK/registry"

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
  hivemq/hivemq-ce:latest >/dev/null || fail "broker did not start"
ok=0; for i in $(seq 1 60); do docker logs "$BROKER_NAME" 2>&1 | grep -q "Started HiveMQ" && { ok=1; break; }; sleep 1; done
[ "$ok" = 1 ] || fail "HiveMQ CE did not start"
docker logs "$BROKER_NAME" 2>&1 | grep -qi "sparkplug" || fail "the aware extension did not load"
docker run -d --name "$WATCH_NAME" --add-host=host.docker.internal:host-gateway eclipse-mosquitto:2 \
  mosquitto_sub -h host.docker.internal -q 1 -v -t 'uns/v1/#' -t 'gate/phase' -F '%I r=%r %t %p' >/dev/null || fail "recorder did not start"
sleep 2
java -cp "$SIM_CP" yggdrasil.bifrost.sim.SimMain > "$LOG/sim.log" 2>&1 &
ok=0; for i in $(seq 1 30); do grep -q "OPC-UA sim listening" "$LOG/sim.log" 2>/dev/null && { ok=1; break; }; sleep 1; done
[ "$ok" = 1 ] || fail "OPC UA sim did not start"

phase() { echo "[GATE] phase $1: $2"; docker exec "$WATCH_NAME" mosquitto_pub -h host.docker.internal -q 1 -t gate/phase -m "$1"; }
bridge() { java -cp "$BRIDGE_CP" yggdrasil.sparkplug.JsonBridgeMain "$MQ" "$GROUP" gate-bridge "$(win "$(pwd)/$WORK/$1")" >> "$LOG/bridge.log" 2>&1 & }
muninn() { java -cp "$MUNINN_CP" yggdrasil.muninn.MuninnMain feed "$REG" "$REF" "$1" "$EP" "$NS_URI" Line1/Mixer1 "$MQ" "$GROUP" "$EDGE" --session 1000 ${HIER[@]+"${HIER[@]}"} "${@:2}" >> "$LOG/muninn.log" 2>&1 & }
status() { OPCUA_URL="$EP" java -cp "$HEIMDALL_CP" yggdrasil.bifrost.heimdall.SimStatusWriter "ns=2;s=Sim/Line1/Mixer1.$1.StatusCode" "$2" >> "$LOG/status.log" 2>&1 || fail "status write $1=$2"; }

phase 1 "governed bridge allowing A, Muninn births A${DEVICE:+ on device $DEVICE}"
bridge profiles-a.json; sleep 4
muninn 1.0.0; sleep 8
phase 2 "Rpm Uncertain (0x40000000), Temp Uncertain_LastUsableValue (0x40900000)"
status Rpm 1073741824; status Temp 1083179008; sleep 4
phase 3 "Running Bad (0x80000000)"
status Running 2147483648; sleep 4
status Rpm 0; status Temp 0; status Running 0; sleep 3
phase 4 "bridge killed, then restarted"
stop_main yggdrasil.sparkplug.JsonBridgeMain; sleep 3
bridge profiles-a.json; sleep 8
phase 5 "Muninn killed"
stop_main yggdrasil.muninn.MuninnMain; sleep 4
phase 6 "Muninn restarted"
muninn 1.0.0; sleep 6
phase 7 "Muninn restarted with --inject-bogus Secret; waiting for the bridge to mark and clear Secret"
stop_main yggdrasil.muninn.MuninnMain; sleep 2
muninn 1.0.0 --inject-bogus Secret; sleep 130
phase 8 "Muninn births B while the bridge allows only A"
stop_main yggdrasil.muninn.MuninnMain; sleep 2
muninn 1.1.0; sleep 6
phase 9 "bridge restarted allowing A and B, Muninn births A"
stop_main yggdrasil.muninn.MuninnMain; stop_main yggdrasil.sparkplug.JsonBridgeMain; sleep 2
bridge profiles-ab.json; sleep 6
muninn 1.0.0; sleep 6
phase 10 "Muninn births B"
stop_main yggdrasil.muninn.MuninnMain; sleep 2
muninn 1.1.0; sleep 6
phase 11 "end"
sleep 1
docker logs "$WATCH_NAME" > "$LOG/uns.log" 2>&1

echo "[GATE] step 3: judge the recorded UNS output"
python scripts/check-json-bridge-muninn.py "$LOG/uns.log" "$(cat "$WORK/sha-1.0.0.txt")" "$(cat "$WORK/sha-1.1.0.txt")" ${DEVICE:+"$DEVICE"} \
  || fail "UNS output did not match (log: $LOG/uns.log)"
echo "[GATE] PASS run-json-bridge-muninn-gate.sh${DEVICE:+ --device}"
