#!/usr/bin/env bash
# JSON bridge end-to-end gate: Muninn (persistent Sparkplug B session over Bifrost's OPC UA sim)
# -> HiveMQ CE with the Sparkplug Aware Extension -> JsonBridgeMain (governed profile).
# A plain MQTT subscriber records uns/v1/# and scripts/check-json-bridge-muninn.py judges it;
# scripts/check-json-bridge-muninn-selftest.py then shows that tampered copies of the record fail.
# A second subscriber records the Sparkplug input (spBv1.0/#, payloads in hex), and
# scripts/check-json-bridge-fields.py compares each bridge output with the sample it came from
# (value, state, times, session) and judges the session-recovery phases 11-14; its --selftest
# shows that tampered copies fail.
#
# Phases (contract docs/uns-json-bridge-contract.md §8 scenario numbers in brackets):
#   1 VERIFIED birth, LIVE values with Quality 192
#   2 Uncertain and Uncertain_LastUsableValue samples [2, 3]
#   3 Bad sample
#   4 bridge killed and restarted [13, 10]
#   5 Muninn killed: Will NDEATH [5]
#   6 Muninn restarted, the next bdSeq from its session store [14]
#   7 Muninn restarted with --inject-bogus Secret: Secret vanishes [19] (waits until it is cleared,
#     about 2 minutes on the node path, 1 minute on the device path); a new subscriber then
#     records what is retained
#   8 Muninn births definition B while the bridge allows only A [15]
#   9 bridge restarted allowing A and B, Muninn births A
#  10 Muninn births B: rollout without DIGEST_MISMATCH [16]
#  11 Muninn restarted with --primary-host gate-host; the host is online, so it births (bdSeq n)
#  12 the host goes offline: Muninn publishes NDEATH and reconnects with bdSeq n+1 without a birth;
#     a new subscriber records what is retained
#  13 the host is online again: new NBIRTH (bdSeq n+1) and new samples
#  14 a late NDEATH with the earlier bdSeq n is published; a new subscriber records what is retained
#
# Signed by default. The work directory is emptied once, at the start; the gate then publishes
# two recipe versions (Line1-Mixer 1.0.0 = definition A, 1.1.0 = definition B) signed with
# Bifrost's CLI (identity keygen, provenance publish --by --by-key) into REG=$WORK/registry, and
# with --device also a signed hierarchy release (mapping approve, mapping publish with proposer
# and approver keys) of Bifrost's equipment-hierarchy fixture into $WORK/signed-mappings (Bifrost
# writes the release under its mappings/ directory, which is what Muninn's --hierarchy reads).
# Before any Muninn start it checks both recipes (hashes, attestation, publish grant) and with
# --device the hierarchy (hash chain, approval and head attestations, record-line-a resolved),
# with Bifrost's verifiers and its own hash checks, then records the path and SHA-256 of every
# file Muninn reads. Each Muninn start first compares that list again: a lost, changed or added
# file, or an argument path other than the verified one, fails the run before Muninn starts.
# Muninn gets neither --allow-unsigned-recipe nor --allow-unsigned-hierarchy, and the node path
# gets no --hierarchy. A missing required file is BLOCKED (exit 3), a failed verification FAIL
# (exit 1); neither starts Muninn. The private keys live in $WORK/.keys and are deleted after
# publishing. logs/order.txt records the order of the steps, logs/verification.txt the evidence.
#
# --unsigned-exception keeps the earlier unsigned run apart: the gate writes the registry pair
# itself, --device uses the mapping release committed in ../muninn/src/test/resources/bifrost-mappings
# (override: MUNINN_MAPPINGS), and Muninn is told to allow both unsigned inputs by name. Its result
# is reported as an unsigned exception and is not a signed result. Output goes to a separate
# directory (build/json-bridge-gate[-device]-unsigned).
#
# --control <name> runs a negative control on the signed path and passes (exit 0) only when the
# expected refusal happens and Muninn was started 0 times:
#   head-changed            (--device) the hierarchy head changed after verification: FAIL at the
#                           pre-start comparison
#   arg-path-changed        (--device) --hierarchy pointed at a byte-identical copy of the verified
#                           release: FAIL at the pre-start comparison
#   bad-signature           one character of the 1.0.0 attestation signature changed: FAIL at verification
#   missing-path            the 1.1.0 attestation removed: BLOCKED at verification
#   bad-hierarchy-signature (--device) one character of the head attestation signature changed: FAIL
#   missing-hierarchy-path  (--device) the approval attestation removed: BLOCKED
# --prepare-only stops after the verification and one pre-start comparison (no Docker, no Muninn);
# it needs only the Bifrost gates jar, and its PREPARED line is not a gate pass.
#
# Needs Docker, host ports 1883 and 48400 free, Python 3, and side-by-side checkouts:
#   ../muninn  (mvn install -> target/muninn.jar)
#   ../bifrost (mvn install -> sim/target/bifrost-sim.jar, heimdall/target/bifrost-heimdall.jar,
#              gates/target/bifrost-gates.jar; core/src/test/resources/mapping-fixtures/equipment-hierarchy)
#   hivemq-extensions/hivemq-sparkplug-aware-extension (see hivemq-extensions/README.md)
# Each classpath can be overridden: MUNINN_CP, SIM_CP, HEIMDALL_CP, GATES_JAR, BRIDGE_CP; and
# AWARE_EXT, MUNINN_FIXTURE, HIER_BUNDLE (signed --device) and MUNINN_MAPPINGS (--unsigned-exception
# --device only; the signed path refuses it, its hierarchy is made in the work directory).
# Without BRIDGE_CP the script runs mvn compile and dependency:build-classpath.
# The broker and recorder images are pinned by digest (HIVEMQ_IMAGE, MOSQUITTO_IMAGE override them).
# The script stops only the processes and containers it started, and fails if a port is taken.
# logs/versions.txt records the commits, image digests and tool versions of the run; the broker,
# recorder, judge and selftest output stays in logs/ when a run fails; logs/outcome.txt has the result.
#
#   bash scripts/run-json-bridge-muninn-gate.sh                       # expect: [GATE] PASS ... exit 0
#   bash scripts/run-json-bridge-muninn-gate.sh --device              # expect: [GATE] PASS ... exit 0
#   bash scripts/run-json-bridge-muninn-gate.sh --device --control head-changed  # expect: [GATE] PASS control ...
#   bash scripts/run-json-bridge-muninn-gate.sh --unsigned-exception  # expect: [GATE] PASS ... (unsigned exception)
set -euo pipefail  # grep reads docker logs to the end (no -q), so the pipe never fails on SIGPIPE
cd "$(dirname "$0")/.."

command -v cygpath >/dev/null 2>&1 || cygpath() { printf '%s\n' "${@: -1}"; }
if command -v cygpath >/dev/null 2>&1 && [ "$(uname -o 2>/dev/null)" = "Msys" ]; then SEP=';'; else SEP=':'; fi
win() { cygpath -m "$1"; }

usage() { echo "usage: $0 [--device] [--unsigned-exception | --control <name>] [--prepare-only]  (see the header for the controls)"; exit 2; }
DEVICE=""; SIGNED=1; CONTROL=""; PREPARE_ONLY=0
while [ $# -gt 0 ]; do
  case "$1" in
    --device) DEVICE="synthetic-site:record-line-a" ;;
    --unsigned-exception) SIGNED=0 ;;
    --control) [ $# -ge 2 ] || usage; CONTROL="$2"; shift ;;
    --prepare-only) PREPARE_ONLY=1 ;;
    *) usage ;;
  esac
  shift
done
case "$CONTROL" in
  "") ;;
  head-changed|arg-path-changed) EXPECT=(FAIL prestart-mismatch) ;;
  bad-signature) EXPECT=(FAIL verify-recipe) ;;
  missing-path|missing-hierarchy-path) EXPECT=(BLOCKED missing-path) ;;
  bad-hierarchy-signature) EXPECT=(FAIL verify-hierarchy) ;;
  *) usage ;;
esac
case "$CONTROL" in
  head-changed|arg-path-changed|bad-hierarchy-signature|missing-hierarchy-path)
    [ -n "$DEVICE" ] || { echo "--control $CONTROL needs --device"; usage; } ;;
esac
if [ "$SIGNED" = 0 ] && { [ -n "$CONTROL" ] || [ "$PREPARE_ONLY" = 1 ]; }; then
  echo "--control and --prepare-only run on the signed path only"; usage
fi
if [ "$SIGNED" = 1 ] && [ -n "${MUNINN_MAPPINGS:-}" ]; then
  echo "MUNINN_MAPPINGS is for --unsigned-exception: the signed path makes its hierarchy in the work directory"; exit 2
fi

WORK="build/json-bridge-gate${DEVICE:+-device}"
[ "$SIGNED" = 1 ] || WORK="$WORK-unsigned"
[ -z "$CONTROL" ] || WORK="$WORK-control-$CONTROL"
LOG="$WORK/logs"
MUNINN_CP="${MUNINN_CP:-$(win "$(pwd)/../muninn/target/muninn.jar")}"
SIM_CP="${SIM_CP:-$(win "$(pwd)/../bifrost/sim/target/bifrost-sim.jar")}"
HEIMDALL_CP="${HEIMDALL_CP:-$(win "$(pwd)/../bifrost/heimdall/target/bifrost-heimdall.jar")}"
GATES_JAR="${GATES_JAR:-$(win "$(pwd)/../bifrost/gates/target/bifrost-gates.jar")}"
AWARE_EXT="${AWARE_EXT:-$(pwd)/hivemq-extensions/hivemq-sparkplug-aware-extension}"
MUNINN_FIXTURE="${MUNINN_FIXTURE:-../muninn/scripts/fixtures/Line1-Mixer-1.0.0.json}"
HIER_BUNDLE="${HIER_BUNDLE:-../bifrost/core/src/test/resources/mapping-fixtures/equipment-hierarchy}"
# HiveMQ CE 2026.5 and eclipse-mosquitto 2, the images the gate last passed with
HIVEMQ_IMAGE="${HIVEMQ_IMAGE:-hivemq/hivemq-ce@sha256:bac6d4d1d815bffe4bc9a7fca8d06ea12b32d34f84ef2f1851ff4548560ee67b}"
MOSQUITTO_IMAGE="${MOSQUITTO_IMAGE:-eclipse-mosquitto@sha256:75d6662dee52c947dc9dd9c29f1d8d7ffef78ddaf38001caa09755681e8bbc98}"
BROKER_NAME="sgl-json-bridge-gate-hivemq"
WATCH_NAME="sgl-json-bridge-gate-watch"
SPB_NAME="sgl-json-bridge-gate-spb"
EP="opc.tcp://localhost:48400"
NS_URI="urn:bifrost:opcua:sim"
MQ="tcp://localhost:1883"
GROUP="Line1"
EDGE="recipe-edge"
REF="Line1-Mixer"
STREAM="hierarchy-line"
EQUIPMENT="record-line-a"
HOST_ID="gate-host"
BRIDGE_PID=""; MUNINN_PID=""; SIM_PID=""; STARTS=0
MODE="$([ -n "$DEVICE" ] && echo "device $DEVICE" || echo node), $([ "$SIGNED" = 1 ] && echo signed || echo unsigned exception)${CONTROL:+, control $CONTROL}"

order() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $*" >> "$LOG/order.txt"; echo "[GATE] order: $*"; }

# One place decides the result. $1 PASS, PREPARED, FAIL or BLOCKED; $2 a reason code; $3 the message.
finish() {
  trap - EXIT; cleanup
  if [ -d "$LOG" ]; then
    printf 'outcome=%s\ncode=%s\nmuninnStarts=%s\nmode=%s\nmessage=%s\n' "$1" "$2" "$STARTS" "$MODE" "$3" > "$LOG/outcome.txt"
  fi
  if [ -n "$CONTROL" ]; then
    if [ "$1" = "${EXPECT[0]}" ] && [ "$2" = "${EXPECT[1]}" ] && [ "$STARTS" = 0 ]; then
      echo "[GATE] PASS control $CONTROL${DEVICE:+ --device}: ${EXPECT[0]} ($2: $3); Muninn started 0 times"; exit 0
    fi
    echo "[GATE] FAIL control $CONTROL${DEVICE:+ --device}: expected ${EXPECT[0]} (${EXPECT[1]}) with 0 Muninn starts, got $1 ($2: $3) with $STARTS"
    [ "$1" = BLOCKED ] && exit 3 || exit 1
  fi
  case "$1" in
    PASS) echo "[GATE] PASS run-json-bridge-muninn-gate.sh${DEVICE:+ --device} ($MODE)$([ "$SIGNED" = 1 ] || echo '; not a signed result')"; exit 0 ;;
    PREPARED) echo "[GATE] PREPARED ($MODE): $3 (not a gate pass)"; exit 0 ;;
    BLOCKED) echo "[GATE] BLOCKED ($2): $3"; exit 3 ;;
    *) echo "[GATE] FAIL ($2): $3"; exit 1 ;;
  esac
}
fail() { finish FAIL "$1" "$2"; }       # $1 reason code, $2 message
blocked() { finish BLOCKED "$1" "$2"; }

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

DOCKER_USED=0
cleanup() {
  stop_bridge; stop_muninn; stop_pid "$SIM_PID"; SIM_PID=""
  rm -rf "$WORK/.keys"
  [ "$DOCKER_USED" = 1 ] || return 0
  if [ -d "$LOG" ]; then
    docker logs "$BROKER_NAME" > "$LOG/broker.log" 2>&1 || true
    [ -s "$LOG/uns.log" ] || docker logs "$WATCH_NAME" > "$LOG/uns.log" 2>&1 || true
    [ -s "$LOG/spb.log" ] || docker logs "$SPB_NAME" > "$LOG/spb.log" 2>&1 || true
  fi
  docker rm -f "$BROKER_NAME" "$WATCH_NAME" "$SPB_NAME" >/dev/null 2>&1 || true
}

# Step 0: the work directory, emptied once now and not again until the run ends.
rm -rf "$WORK"; mkdir -p "$LOG" "$WORK/registry"
trap 'finish FAIL gate "the script stopped at line $LINENO"' EXIT
[ "$(find "$WORK" -type f | wc -l | tr -d ' ')" = 0 ] || fail gate "$WORK is not empty after the initialisation"
order "init: $WORK emptied, logs and registry created (0 files); mode $MODE"

echo "[GATE] step 0: preflight"
need() { [ -f "$1" ] || [ -d "$1" ] || case "$1" in *"$SEP"*) ;; *) blocked missing-prerequisite "missing $1 ($2)";; esac; }
[ -f "$MUNINN_FIXTURE" ] || blocked missing-prerequisite "missing $MUNINN_FIXTURE"
if [ "$SIGNED" = 1 ]; then
  need "$GATES_JAR" "build Bifrost's gates jar first"
  [ -z "$DEVICE" ] || need "$HIER_BUNDLE/proposal.json" "Bifrost's equipment-hierarchy fixture"
fi
if [ "$PREPARE_ONLY" = 0 ]; then
  for f in "$MUNINN_CP" "$SIM_CP" "$HEIMDALL_CP"; do need "$f" "build the sibling repository first"; done
  [ -f "$AWARE_EXT/hivemq-extension.xml" ] || blocked missing-prerequisite "missing the aware extension at $AWARE_EXT (see hivemq-extensions/README.md)"
fi

# Step 1: the two definitions. A is Muninn's fixture, B the same bytes with version 1.1.0 and another Temp range.
echo "[GATE] step 1: definitions A (1.0.0) and B (1.1.0)$([ "$SIGNED" = 1 ] && echo ', published signed' || echo ', unsigned registry pair')"
mkdir -p "$WORK/.src"
python - "$MUNINN_FIXTURE" "$WORK/.src" <<'EOF'
import os, sys
fixture, out = sys.argv[1], sys.argv[2]
a = open(fixture, 'rb').read()
b = a.replace(b'"version":"1.0.0"', b'"version":"1.1.0"').replace(b'"high":450.0', b'"high":500.0')
assert a != b, 'fixture changed shape: definition B would equal A'
for version, data in (('1.0.0', a), ('1.1.0', b)):
    open(os.path.join(out, f'Line1-Mixer-{version}.json'), 'wb').write(data)
EOF
REG_DIR="$WORK/registry"
REG="$(win "$(pwd)/$REG_DIR")"
GATES_LOG="$LOG/bifrost-cli.log"
gates() { java -jar "$GATES_JAR" "$@"; }
sha() { sha256sum "$1" | cut -c1-64; }

if [ "$SIGNED" = 1 ]; then
  # The exact bytes, committed with fixed dates and no line-ending conversion, so the blob is the file.
  SRC="$WORK/.src"
  git -c init.defaultBranch=main init -q "$SRC"
  git -C "$SRC" config core.autocrlf false
  git -C "$SRC" config core.safecrlf false
  printf '* -text\n' > "$SRC/.gitattributes"
  git -C "$SRC" add -A
  GIT_AUTHOR_NAME=gate GIT_AUTHOR_EMAIL=gate@json-bridge.invalid GIT_AUTHOR_DATE='2026-01-01T00:00:00Z' \
  GIT_COMMITTER_NAME=gate GIT_COMMITTER_EMAIL=gate@json-bridge.invalid GIT_COMMITTER_DATE='2026-01-01T00:00:00Z' \
    git -C "$SRC" -c commit.gpgsign=false commit -q -m "Line1-Mixer 1.0.0 and 1.1.0"
  KEYS="$WORK/.keys"; mkdir -p "$KEYS" "$REG_DIR/identity"
  KEYS_WIN="$(win "$(pwd)/$KEYS")"
  gates identity keygen recipe-publisher --out "$KEYS_WIN" 2>>"$GATES_LOG" | head -1 > "$REG_DIR/identity/authorized-keys.jsonl" \
    || fail publish "identity keygen recipe-publisher failed"
  grep -q '"principal" *: *"recipe-publisher"' "$REG_DIR/identity/authorized-keys.jsonl" || fail publish "keygen printed no authorized-keys line"
  printf '%s\n' '{"version":"1","default":"deny","rules":[{"id":"publish-Line1-Mixer","principal":"recipe-publisher","action":"publish","target":"recipe-publication","kind":"recipe-setpoints","ref":"Line1-Mixer"}]}' \
    > "$REG_DIR/identity/activation-policy.json"
  for v in 1.0.0 1.1.0; do
    gates provenance publish "$REG" "$(win "$(pwd)/$SRC")" "Line1-Mixer-$v.json" "$REF" "$v" \
      --by recipe-publisher --by-key "$KEYS_WIN/recipe-publisher.key" >>"$GATES_LOG" 2>&1 \
      || fail publish "provenance publish $REF@$v failed (log: $GATES_LOG)"
  done
  order "signed material: recipes $REF 1.0.0 and 1.1.0 published by recipe-publisher into $REG_DIR"
  if [ -n "$DEVICE" ]; then
    HREG_DIR="$WORK/signed-mappings"
    MUNINN_MAPPINGS="$HREG_DIR/mappings"
    HREG="$(win "$(pwd)/$HREG_DIR")"
    mkdir -p "$HREG_DIR/identity"
    : > "$HREG_DIR/identity/authorized-keys.jsonl"
    for who in proposer approver; do
      gates identity keygen "$who" --out "$KEYS_WIN" 2>>"$GATES_LOG" | head -1 >> "$HREG_DIR/identity/authorized-keys.jsonl" \
        || fail publish "identity keygen $who failed"
    done
    [ "$(wc -l < "$HREG_DIR/identity/authorized-keys.jsonl" | tr -d ' ')" = 2 ] || fail publish "expected two hierarchy keys"
    printf '%s\n' '{"version":"1","default":"deny","rules":[{"id":"publish-hierarchy-line","principal":"proposer","action":"publish","target":"mapping-publication","kind":"mapping-release","ref":"hierarchy-line"},{"id":"approve-hierarchy-line","principal":"approver","action":"approve","target":"mapping-publication","kind":"mapping-release","ref":"hierarchy-line"}]}' \
      > "$HREG_DIR/identity/activation-policy.json"
    cp -R "$HIER_BUNDLE" "$WORK/.src/hierarchy-bundle"
    BUNDLE_WIN="$(win "$(pwd)/$WORK/.src/hierarchy-bundle")"
    SIGNERS=(--by proposer --by-key "$KEYS_WIN/proposer.key" --approved-by approver --approved-by-key "$KEYS_WIN/approver.key")
    gates mapping approve "$HREG" "$BUNDLE_WIN" approval-line-a "${SIGNERS[@]}" >>"$GATES_LOG" 2>&1 \
      || fail publish "mapping approve failed (log: $GATES_LOG)"
    gates mapping publish "$HREG" "$BUNDLE_WIN" release 1.0.0 --approval approval-line-a "${SIGNERS[@]}" >>"$GATES_LOG" 2>&1 \
      || fail publish "mapping publish failed (log: $GATES_LOG)"
    order "signed material: hierarchy release 1.0.0 on $STREAM approved (approval-line-a) and published into $HREG_DIR"
  fi
  rm -rf "$KEYS"
  order "private keys deleted"
else
  python - "$WORK" <<'EOF'
import hashlib, json, os, sys
work = sys.argv[1]
for version in ('1.0.0', '1.1.0'):
    data = open(os.path.join(work, '.src', f'Line1-Mixer-{version}.json'), 'rb').read()
    d = os.path.join(work, 'registry', 'recipe', 'Line1-Mixer', version)
    os.makedirs(d)
    open(os.path.join(d, 'recipe-setpoints.yaml'), 'wb').write(data)
    json.dump({'ref': 'Line1-Mixer', 'version': version, 'defRef': f'Line1-Mixer-{version}.json',
               'contentSha256': hashlib.sha256(data).hexdigest()}, open(os.path.join(d, 'manifest.json'), 'w'))
EOF
  MUNINN_MAPPINGS="${MUNINN_MAPPINGS:-../muninn/src/test/resources/bifrost-mappings}"
  order "unsigned registry pair written into $REG_DIR (unsigned exception)"
fi

# Controls that change the published material before the verification.
case "$CONTROL" in
  missing-path) rm -f "$REG_DIR/recipe/$REF/1.1.0/manifest.dsse.json"; order "control: removed recipe/$REF/1.1.0/manifest.dsse.json" ;;
  missing-hierarchy-path) rm -f "$MUNINN_MAPPINGS/attestations/approval-line-a.dsse.json"; order "control: removed attestations/approval-line-a.dsse.json" ;;
  bad-signature|bad-hierarchy-signature)
    if [ "$CONTROL" = bad-signature ]; then target="$REG_DIR/recipe/$REF/1.0.0/manifest.dsse.json"; else target="$MUNINN_MAPPINGS/head-attestations/$STREAM.dsse.json"; fi
    python - "$target" <<'EOF'
import re, sys
p = sys.argv[1]
b = open(p, 'rb').read().decode('utf-8')
m = re.search(r'"sig"\s*:\s*"([A-Za-z0-9+/=]{16,})"', b)
i = m.start(1) + 8
out = b[:i] + ('B' if b[i] != 'B' else 'C') + b[i + 1:]
open(p, 'wb').write(out.encode('utf-8'))
EOF
    order "control: changed one character of the signature in ${target#"$WORK/"}" ;;
esac

# Step 2: verify everything Muninn will read, before it starts.
echo "[GATE] step 2: verify the recipes$([ -n "$DEVICE" ] && echo ' and the hierarchy') before Muninn starts"
VER="$LOG/verification.txt"; : > "$VER"
RECIPES_OK=0
for v in 1.0.0 1.1.0; do
  d="$REG_DIR/recipe/$REF/$v"
  files=("$d/recipe-setpoints.yaml" "$d/manifest.json")
  [ "$SIGNED" = 0 ] || files+=("$d/manifest.dsse.json" "$REG_DIR/identity/authorized-keys.jsonl" "$REG_DIR/identity/activation-policy.json")
  for f in "${files[@]}"; do [ -f "$f" ] || blocked missing-path "missing $f"; done
  [ "$(sha "$d/recipe-setpoints.yaml")" = "$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["contentSha256"])' "$d/manifest.json")" ] \
    || fail verify-recipe "$REF@$v: recipe-setpoints.yaml is not the contentSha256 of manifest.json"
  cmp -s "$d/recipe-setpoints.yaml" "$WORK/.src/Line1-Mixer-$v.json" || fail verify-recipe "$REF@$v: the published body differs from the source"
  sha "$d/recipe-setpoints.yaml" > "$WORK/sha-$v.txt"
  if [ "$SIGNED" = 1 ]; then
    out="$(gates provenance verify-attestation "$REG" "$REF" "$v" 2>&1)" && rc=0 || rc=$?
    echo "$out" >> "$GATES_LOG"
    reason="$(printf '%s\n' "$out" | tr -d '\r' | grep -o -E '=> (OK|REFUSED .*)' | head -1 || true)"
    [ "$rc" = 0 ] || fail verify-recipe "provenance verify-attestation $REF@$v exited $rc ${reason:-}"
    echo "recipe $REF@$v: contentSha256 $(cat "$WORK/sha-$v.txt") matches the body; provenance verify-attestation (attestation, publisher key, publish grant) $reason" >> "$VER"
  else
    echo "recipe $REF@$v: contentSha256 $(cat "$WORK/sha-$v.txt") matches the body; unsigned (exception)" >> "$VER"
  fi
  RECIPES_OK=$((RECIPES_OK + 1))
done
echo "recipes verified: $RECIPES_OK/2" >> "$VER"
order "recipes verified $RECIPES_OK/2"

HIER=()
if [ -n "$DEVICE" ]; then
  # Only now, with the material in place, is the head read and record-line-a resolved.
  [ -f "$MUNINN_MAPPINGS/heads/$STREAM.json" ] || blocked missing-path "missing the mapping release at $MUNINN_MAPPINGS"
  if [ "$SIGNED" = 1 ]; then
    for f in "$HREG_DIR/identity/authorized-keys.jsonl" "$HREG_DIR/identity/activation-policy.json" \
             "$MUNINN_MAPPINGS/head-attestations/$STREAM.dsse.json" "$MUNINN_MAPPINGS/attestations/approval-line-a.dsse.json"; do
      [ -f "$f" ] || blocked missing-path "missing $f"
    done
  fi
  # Signed: every payload file release.json lists must be present. Unsigned exception: the release committed in
  # Muninn keeps only the files Muninn reads (proposal.json and the hierarchy), the others are checked when present.
  resolved="$(python - "$MUNINN_MAPPINGS" "$STREAM" "$EQUIPMENT" "$SIGNED" <<'EOF'
import hashlib, json, os, sys
mappings, stream, equipment, signed = sys.argv[1:]
sha = lambda b: hashlib.sha256(b).hexdigest()
def read(*p):
    path = os.path.join(mappings, *p)
    if not os.path.isfile(path):
        print('missing-path missing ' + path); sys.exit(3)
    return open(path, 'rb').read()
head = json.loads(read('heads', stream + '.json'))
rel = ('releases', head['id'], head['version'])
release_bytes = read(*rel, 'release.json')
if sha(release_bytes) != head['sha256']:
    print('verify-hierarchy release.json is not the sha256 the head names'); sys.exit(1)
release = json.loads(release_bytes)
files = {f['path']: f['sha256'] for f in release['files']}
proposal = json.loads(read(*rel, 'payload', 'proposal.json'))
hier = [f for f in proposal['files'] if f['kind'] == 'equipment-hierarchy']
if len(hier) != 1:
    print('verify-hierarchy expected one equipment hierarchy'); sys.exit(1)
needed = {'payload/proposal.json', 'payload/' + hier[0]['path']}
if not needed <= files.keys():
    print('verify-hierarchy release.json does not list ' + ', '.join(sorted(needed - files.keys()))); sys.exit(1)
checked = 0
for path, digest in files.items():
    if signed == '0' and path not in needed and not os.path.isfile(os.path.join(mappings, *rel, *path.split('/'))):
        continue
    if sha(read(*rel, *path.split('/'))) != digest:
        print('verify-hierarchy ' + path + ' does not match release.json'); sys.exit(1)
    checked += 1
nodes = {n['equipmentInstanceId']: n for n in json.loads(read(*rel, 'payload', *hier[0]['path'].split('/')))['nodes']}
ids, cur = [], equipment
while cur is not None:
    if cur not in nodes or cur in ids:
        print('verify-hierarchy cannot resolve ' + equipment); sys.exit(1)
    ids.insert(0, cur); cur = nodes[cur].get('parentEquipmentInstanceId')
print(f"ok {head['id']} {head['version']} {head['sha256']} {checked}/{len(files)} {':'.join(ids)} {release['approval']['payload']['approvalId']}")
EOF
)" && rc=0 || rc=$?
  case "$rc" in
    0) ;;
    3) blocked missing-path "${resolved#missing-path }" ;;
    *) fail verify-hierarchy "${resolved#verify-hierarchy }" ;;
  esac
  read -r _ HREL HVER HSHA HFILES HPATH HAPPROVAL <<< "$resolved"
  [ "$HPATH" = "$DEVICE" ] || fail verify-hierarchy "$EQUIPMENT resolves to $HPATH, expected $DEVICE"
  if [ "$SIGNED" = 1 ]; then
    out="$(gates mapping verify-head "$HREG" "$STREAM" 2>&1)" && rc=0 || rc=$?
    echo "$out" >> "$GATES_LOG"
    [ "$rc" = 0 ] || fail verify-hierarchy "mapping verify-head $STREAM exited $rc: $(printf '%s' "$out" | tail -1 | cut -c1-200)"
    head_line="$(printf '%s\n' "$out" | tail -1 | python -c 'import json,sys; d=json.loads(sys.stdin.read()); print("head version %s signed by %s and %s, expires %s" % (d["headVersion"], d["publishedBy"], d["approvedBy"], d["expires"]))')"
    out="$(gates mapping verify-attestation "$HREG" "$HREL" "$HVER" "$HSHA" 2>&1)" && rc=0 || rc=$?
    echo "$out" >> "$GATES_LOG"
    [ "$rc" = 0 ] || fail verify-hierarchy "mapping verify-attestation $HREL@$HVER exited $rc: $(printf '%s' "$out" | tail -1 | cut -c1-200)"
    echo "hierarchy $STREAM: release $HREL@$HVER sha256 $HSHA, $HFILES payload files match; approval $HAPPROVAL attested (mapping verify-attestation); $head_line (mapping verify-head); $EQUIPMENT -> $HPATH" >> "$VER"
  else
    echo "hierarchy $STREAM: release $HREL@$HVER sha256 $HSHA, $HFILES payload files match; unsigned (exception); $EQUIPMENT -> $HPATH" >> "$VER"
  fi
  echo "hierarchy verified: 1/1" >> "$VER"
  VERIFIED_MAPPINGS="$(cd "$MUNINN_MAPPINGS" && win "$(pwd)")"
  HIER=(--hierarchy "$VERIFIED_MAPPINGS" "$STREAM" "$EQUIPMENT")
  order "hierarchy verified 1/1; --hierarchy $VERIFIED_MAPPINGS $STREAM $EQUIPMENT"
fi
sed 's/^/[GATE] /' "$VER"

# The path and SHA-256 of every file Muninn reads: the recipe registry and, on the device path, the hierarchy registry.
snapshot() {
  local roots=("$REG_DIR")
  if [ -n "$DEVICE" ]; then roots+=("${HREG_DIR:-$MUNINN_MAPPINGS}"); fi
  find "${roots[@]}" -type f | LC_ALL=C sort | while IFS= read -r f; do sha256sum "$f"; done
}
snapshot > "$LOG/verified-files.sha256"
VERIFIED_REG="$REG"
order "verified file list: $(wc -l < "$LOG/verified-files.sha256" | tr -d ' ') files (logs/verified-files.sha256)"

if [ "$CONTROL" = head-changed ]; then
  printf '\n' >> "$MUNINN_MAPPINGS/heads/$STREAM.json"
  order "control: changed heads/$STREAM.json after the verification"
elif [ "$CONTROL" = arg-path-changed ]; then
  cp -R "$HREG_DIR" "$WORK/.src/signed-mappings-copy"
  HIER[1]="$(win "$(pwd)/$WORK/.src/signed-mappings-copy/mappings")"
  order "control: --hierarchy now points at a copy of the verified release (${HIER[1]})"
fi

PRESTART=0
prestart_check() {  # before every Muninn start: the verified files unchanged, the arguments the verified paths
  PRESTART=$((PRESTART + 1))
  snapshot > "$LOG/prestart-$PRESTART.sha256"
  if ! cmp -s "$LOG/verified-files.sha256" "$LOG/prestart-$PRESTART.sha256"; then
    diff "$LOG/verified-files.sha256" "$LOG/prestart-$PRESTART.sha256" > "$LOG/prestart-diff.txt" || true
    fail prestart-mismatch "$(grep -c '^[<>]' "$LOG/prestart-diff.txt") lines of the verified file list differ before Muninn start $((STARTS + 1)) (logs/prestart-diff.txt)"
  fi
  [ "$REG" = "$VERIFIED_REG" ] || fail prestart-mismatch "the registry argument $REG is not the verified $VERIFIED_REG"
  if [ -n "$DEVICE" ]; then
    [ "${HIER[1]:-}" = "$VERIFIED_MAPPINGS" ] || fail prestart-mismatch "the --hierarchy argument ${HIER[1]:-none} is not the verified $VERIFIED_MAPPINGS"
  elif [ "${#HIER[@]}" != 0 ]; then
    fail prestart-mismatch "the node path got a --hierarchy argument"
  fi
  [ "$PRESTART" -gt 1 ] && rm -f "$LOG/prestart-$PRESTART.sha256" \
    || order "pre-start comparison: $(wc -l < "$LOG/prestart-1.sha256" | tr -d ' ') files, 0 lost, 0 changed, 0 added; argument paths match the verified ones"
}

if [ "$PREPARE_ONLY" = 1 ]; then
  prestart_check
  finish PREPARED prepared "recipes $RECIPES_OK/2${DEVICE:+, hierarchy 1/1} verified, pre-start comparison 0 changes"
fi

if [ -z "${BRIDGE_CP:-}" ]; then
  mvn -q compile
  mvn -q dependency:build-classpath -Dmdep.outputFile=target/gate-classpath.txt >/dev/null
  BRIDGE_CP="$(win "$(pwd)/target/classes")$SEP$(cat target/gate-classpath.txt)"
fi
python - <<'EOF' || blocked port-in-use "port 1883 or 48400 is already in use; stop that process first"
import socket, sys
for port in (1883, 48400):
    with socket.socket() as s:
        s.settimeout(1)
        if s.connect_ex(('127.0.0.1', port)) == 0:
            print(f'[GATE] port {port} is in use'); sys.exit(1)
EOF
DOCKER_USED=1
docker rm -f "$BROKER_NAME" "$WATCH_NAME" "$SPB_NAME" >/dev/null 2>&1 || true  # leftovers of an earlier gate run

edge_profiles() {  # the bridge profiles reference the manifests of the same registry Muninn reads
  python - "$WORK" <<'EOF'
import json, os, sys
work = sys.argv[1]
ms = [f'registry/recipe/Line1-Mixer/{v}/manifest.json' for v in ('1.0.0', '1.1.0')]
edge = lambda m: {'edges': {'recipe-edge': {'profile': 'governed', 'manifests': m}}}
json.dump(edge(ms[:1]), open(os.path.join(work, 'profiles-a.json'), 'w'))
json.dump(edge(ms), open(os.path.join(work, 'profiles-ab.json'), 'w'))
EOF
}
edge_profiles

echo "[GATE] step 3: HiveMQ CE with the aware extension, recorders, OPC UA sim"
docker run -d --name "$BROKER_NAME" -p 1883:1883 -e HIVEMQ_ALLOW_ALL_CLIENTS=true \
  -v "$(win "$AWARE_EXT"):/opt/hivemq/extensions/hivemq-sparkplug-aware-extension" \
  "$HIVEMQ_IMAGE" >/dev/null || fail gate "broker did not start"
ok=0; for i in $(seq 1 60); do docker logs "$BROKER_NAME" 2>&1 | grep "Started HiveMQ" >/dev/null && { ok=1; break; }; sleep 1; done
[ "$ok" = 1 ] || fail gate "HiveMQ CE did not start"
docker logs "$BROKER_NAME" 2>&1 | grep 'Extension "Sparkplug Aware Extension" version .* started successfully' >/dev/null \
  || fail gate "the aware extension did not start"
docker run -d --name "$WATCH_NAME" --add-host=host.docker.internal:host-gateway "$MOSQUITTO_IMAGE" \
  mosquitto_sub -h host.docker.internal -q 1 -v -t 'uns/v1/#' -t 'gate/phase' -F '%I r=%r %t %p' >/dev/null || fail gate "recorder did not start"
docker run -d --name "$SPB_NAME" --add-host=host.docker.internal:host-gateway "$MOSQUITTO_IMAGE" \
  mosquitto_sub -h host.docker.internal -q 1 -t 'spBv1.0/#' -t 'gate/phase' -F '%I r=%r %t %x' >/dev/null || fail gate "Sparkplug recorder did not start"
sleep 2
java -cp "$SIM_CP" yggdrasil.bifrost.sim.SimMain > "$LOG/sim.log" 2>&1 & SIM_PID=$!
ok=0; for i in $(seq 1 30); do grep -q "OPC-UA sim listening" "$LOG/sim.log" 2>/dev/null && { ok=1; break; }; sleep 1; done
[ "$ok" = 1 ] || fail gate "OPC UA sim did not start"

rev() { git -C "$1" rev-parse HEAD 2>/dev/null || echo unknown; }
{
  echo "mode: $MODE"
  echo "lab: $(rev .)"
  case "${MUNINN_CP}" in *muninn/target/muninn.jar) echo "muninn: $(rev ../muninn)";; *) echo "muninn: MUNINN_CP override";; esac
  case "${SIM_CP}" in *bifrost/sim/target/*) echo "bifrost: $(rev ../bifrost)";; *) echo "bifrost: SIM_CP override";; esac
  if [ "$SIGNED" = 1 ]; then
    echo "bifrost gates jar sha256: $(sha "$(cygpath -u "$GATES_JAR" 2>/dev/null || echo "$GATES_JAR")")"
    [ -z "$DEVICE" ] || echo "hierarchy bundle: $HIER_BUNDLE"
  fi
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
# Signed path: no allow flag, so Muninn refuses any input without a valid attestation. Unsigned exception: the
# recipe and the hierarchy are unsigned, so Muninn is told to allow both by name (Muninn ad2029b or later).
if [ "$SIGNED" = 1 ]; then TRUST=(); else TRUST=(--allow-unsigned-recipe --allow-unsigned-hierarchy); fi
muninn() {
  if [ "$SIGNED" = 1 ]; then prestart_check; fi
  STARTS=$((STARTS + 1))
  if [ "$STARTS" = 1 ]; then order "Muninn start 1: feed $REF $1${HIER[1]:+ --hierarchy ${HIER[1]}}${TRUST[0]:+ ${TRUST[*]}}"; fi
  java -cp "$MUNINN_CP" yggdrasil.muninn.MuninnMain feed "$REG" "$REF" "$1" "$EP" "$NS_URI" Line1/Mixer1 "$MQ" "$GROUP" "$EDGE" \
    --session 1000 --session-store "$(win "$(pwd)/$WORK/session")" ${TRUST[@]+"${TRUST[@]}"} ${HIER[@]+"${HIER[@]}"} "${@:2}" >> "$LOG/muninn.log" 2>&1 & MUNINN_PID=$!
}
status() { OPCUA_URL="$EP" java -cp "$HEIMDALL_CP" yggdrasil.bifrost.heimdall.SimStatusWriter "ns=2;s=Sim/Line1/Mixer1.$1.StatusCode" "$2" >> "$LOG/status.log" 2>&1 || fail gate "status write $1=$2"; }
host_state() {  # retained STATE of the Primary Host Application Muninn waits for; $1 online, $2 timestamp
  docker exec "$WATCH_NAME" mosquitto_pub -h host.docker.internal -q 1 -r -t "spBv1.0/STATE/$HOST_ID" -m "{\"online\":$1,\"timestamp\":$2}"
}
NODE_PATH="${DEVICE:-_node}"
secret_cleared() { docker logs "$WATCH_NAME" 2>&1 | grep -E "^[^ ]+ r=[01] uns/v1/$GROUP/$EDGE/$NODE_PATH/Secret ?$" >/dev/null; }
# Wait for an event in the record instead of a fixed time: JVM start and the Sparkplug session
# take a variable few seconds. A missing event is left for the judge to report.
UP='_status/state [{].*"online":true'
DOWN='_status/state [{].*"online":false'
BRIDGE_UP='uns/v1/_bridge/gate-bridge [{]"v":1,"online":true[}]'
seen() { docker logs "$WATCH_NAME" 2>&1 | grep -cE "$1" || true; }
await() {  # $1 pattern, $2 count before the start, $3 what is awaited
  for i in $(seq 1 60); do [ "$(seen "$1")" -gt "$2" ] && return 0; sleep 1; done
  echo "[GATE] $3 did not appear within 60 s; the judge will report it"
}
bridge_up() { local n; n=$(seen "$BRIDGE_UP"); bridge "$1"; await "$BRIDGE_UP" "$n" "bridge online"; }
muninn_up() { local n; n=$(seen "$UP"); muninn "$@"; await "$UP" "$n" "Muninn birth"; }
retained() {  # what a new subscriber receives now: 3 s of messages, then those with the retained flag
  # not --retained-only: it ends the subscriber at the first live message, which may come before the retained ones
  docker exec "$WATCH_NAME" mosquitto_sub -h host.docker.internal -q 1 -t "uns/v1/$GROUP/$EDGE/#" -W 3 \
    -F '%I r=%r %t %p' > "$LOG/$1.all" 2> "$LOG/$1.err" || echo "exit $?" >> "$LOG/$1.err"   # 27: the 3 s passed, as expected
  grep -E '^[^ ]+ r=1 ' "$LOG/$1.all" > "$LOG/$1" || true
}
status_bdseq() { docker logs "$WATCH_NAME" 2>&1 | grep '_status/state [{]' | tail -1 | grep -o '"bdSeq":[0-9]*' | cut -d: -f2; }

phase 1 "governed bridge allowing A, Muninn births A${DEVICE:+ on device $DEVICE}"
bridge_up profiles-a.json
muninn_up 1.0.0; sleep 4
if [ "$SIGNED" = 1 ]; then
  grep -q "\[MUNINN\] $REF@1.0.0 attested by recipe-publisher" "$LOG/muninn.log" || fail gate "Muninn did not report the recipe attested by recipe-publisher"
  ! grep -q "is unsigned\|approval unsigned\|head unsigned" "$LOG/muninn.log" || fail gate "Muninn reported unsigned input on the signed path"
  if [ -n "$DEVICE" ]; then
    grep -q "hierarchy $STREAM: approval approval-line-a attested; head version 1 attested by proposer and approver" "$LOG/muninn.log" \
      || fail gate "Muninn did not report the hierarchy approval and head attestations"
  fi
  order "Muninn reported its own verification: $(grep -m1 "attested by recipe-publisher" "$LOG/muninn.log" | tr -d '\r')${DEVICE:+; $(grep -m1 "hierarchy $STREAM:" "$LOG/muninn.log" | tr -d '\r' | cut -c1-120)}"
fi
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
retained retained-7.log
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
phase 11 "Muninn restarted with --primary-host $HOST_ID, host online: birth"
stop_muninn; sleep 2
host_state true "$(date +%s%3N)"
muninn_up 1.1.0 --primary-host "$HOST_ID"; sleep 4
OLD_BDSEQ=$(status_bdseq); [ -n "$OLD_BDSEQ" ] || fail gate "no bdSeq in the edge status"
phase 12 "host offline: Muninn publishes NDEATH and reconnects with the next bdSeq, no birth"
n=$(seen "$DOWN"); host_state false "$(date +%s%3N)"; await "$DOWN" "$n" "NDEATH"; sleep 3
retained retained-12.log
phase 13 "host online again: new NBIRTH with the next bdSeq, then new samples"
n=$(seen "$UP"); host_state true "$(date +%s%3N)"; await "$UP" "$n" "new birth"; sleep 4
phase 14 "late NDEATH of the earlier session (bdSeq $OLD_BDSEQ)"
python scripts/check-json-bridge-fields.py --ndeath "$OLD_BDSEQ" | docker exec -i "$WATCH_NAME" \
  mosquitto_pub -h host.docker.internal -q 1 -t "spBv1.0/$GROUP/NDEATH/$EDGE" -s || fail gate "could not publish the late NDEATH"
sleep 4
retained retained-14.log
phase 15 "end"
sleep 1
docker logs "$WATCH_NAME" > "$LOG/uns.log" 2>&1
docker logs "$SPB_NAME" > "$LOG/spb.log" 2>&1

echo "[GATE] step 4: judge the recorded UNS output, then tamper with it"
ARGS=("$LOG/uns.log" "$(cat "$WORK/sha-1.0.0.txt")" "$(cat "$WORK/sha-1.1.0.txt")" ${DEVICE:+"$DEVICE"} --retained-7 "$LOG/retained-7.log")
python scripts/check-json-bridge-muninn.py "${ARGS[@]}" > "$LOG/check.txt" 2>&1 && judged=0 || judged=$?
cat "$LOG/check.txt"
[ "$judged" = 0 ] || fail judge "UNS output did not match (log: $LOG/uns.log)"
python scripts/check-json-bridge-muninn-selftest.py "${ARGS[@]}" > "$LOG/selftest.txt" 2>&1 && tested=0 || tested=$?
cat "$LOG/selftest.txt"
[ "$tested" = 0 ] || fail judge "the judge did not catch every tampered record"
FARGS=("$LOG/uns.log" "$LOG/spb.log" ${DEVICE:+--device "$DEVICE"} --retained-12 "$LOG/retained-12.log" --retained-14 "$LOG/retained-14.log")
python scripts/check-json-bridge-fields.py "${FARGS[@]}" > "$LOG/fields.txt" 2>&1 && judged=0 || judged=$?
cat "$LOG/fields.txt"
[ "$judged" = 0 ] || fail judge "the bridge output does not match its Sparkplug input or the session recovery (log: $LOG/fields.txt)"
python scripts/check-json-bridge-fields.py --selftest "${FARGS[@]}" > "$LOG/fields-selftest.txt" 2>&1 && tested=0 || tested=$?
cat "$LOG/fields-selftest.txt"
[ "$tested" = 0 ] || fail judge "the field judge did not catch every tampered record"
order "end: $STARTS Muninn starts$([ "$SIGNED" = 1 ] && echo ", each after a pre-start comparison with 0 changes" || echo " (unsigned exception: no pre-start comparison)")"
finish PASS pass "all checks passed"
