"""Judge the UNS output recorded by scripts/run-json-bridge-muninn-gate.sh.

usage: python scripts/check-json-bridge-muninn.py <uns.log> <sha256 of A> <sha256 of B> [<device>]
                                                  [--retained-7 <file>]

Without <device> the values are expected on the node (`_node`); with it (the gate's --device run)
on that Sparkplug device, and nowhere else.

Each log line is `<time> r=<retained> <topic> <payload>` with an ISO 8601 time; `gate/phase <n>`
lines split it into phases. --retained-7 is what a new subscriber received after Secret was
cleared in phase 7. Prints one PASS or FAIL line per check and exits 1 if any check fails.
scripts/check-json-bridge-muninn-selftest.py tampers with a passing record to show that the
checks fail.
"""
import argparse
import json
import re
import sys
from datetime import datetime

BASE = 'uns/v1/Line1/recipe-edge/'
STATUS = BASE + '_status/state'
BRIDGE = 'uns/v1/_bridge/gate-bridge'
MEMBERS = ('Rpm', 'Temp', 'Running', 'Secret')
class _Empty:
    """An empty MQTT payload (a retained value being cleared), unlike JSON null. A singleton."""
    def __copy__(self):
        return self

    def __deepcopy__(self, memo):
        return self

    def __repr__(self):
        return 'EMPTY'


EMPTY = _Empty()

# Phase 7 timing, in seconds (contract §10.4, default vanish timeout 60 s). The node path marks
# Secret when the timeout after the new birth runs out; the device path marks it at the DBIRTH.
MARK_NODE = (50, 90)
MARK_DEVICE = (0, 10)
CLEAR = (50, 90)


def parse_time(text):
    try:
        return datetime.strptime(text, '%Y-%m-%dT%H:%M:%S%z').timestamp()
    except ValueError:
        return None


def load(path):
    """Records in arrival order: dicts with time, phase, topic, retained and body."""
    records, current = [], '0'
    for line in open(path, encoding='utf-8', errors='replace'):
        m = re.match(r'(\S+) r=(\d) (\S+) ?(.*)$', line.rstrip('\r\n'))
        if not m:
            continue
        time, retained, topic, payload = m.groups()
        if topic == 'gate/phase':
            current = payload.strip()
            continue
        if payload == '':
            body = EMPTY
        else:
            try:
                body = json.loads(payload)
            except ValueError:
                body = payload
        records.append({'time': parse_time(time), 'phase': current, 'topic': topic,
                        'retained': retained == '1', 'body': body})
    return records


def judge(records, sha_a, sha_b, device=None, retained7=None):
    """Returns [(check name, passed)] in a fixed order."""
    node = device or '_node'
    results = []

    def check(name, ok):
        results.append((name, bool(ok)))

    def recs(ph, topic):
        return [r for r in records if r['phase'] == ph and r['topic'] == topic]

    def status(ph):
        return [r['body'] for r in recs(ph, STATUS) if isinstance(r['body'], dict)]

    def values(ph, member):
        return [r['body'] for r in recs(ph, BASE + node + '/' + member)]

    def live(b, sha):
        return isinstance(b, dict) and b.get('state') == 'LIVE' and b.get('definitionSha256') == sha

    def stale(b, reason):
        return isinstance(b, dict) and b.get('state') == 'STALE' and b.get('staleReason') == reason

    def ready(s, result, sha):
        d = s.get('definition', {})
        return s.get('online') is True and s.get('ready') is True and d.get('result') == result and d.get('observedSha256') == sha

    s1 = status('1')
    verified = [s for s in s1 if ready(s, 'VERIFIED', sha_a) and s['definition'].get('allowed') == [sha_a]
                and s['definition'].get('ref') == 'Line1-Mixer' and s['definition'].get('version') == '1.0.0']
    check('1 governed birth of A is VERIFIED, online and ready', verified)
    gen1 = verified[0]['generation'] if verified else None
    check('1 every member LIVE with Quality 192 and the digest of A',
          all(any(live(b, sha_a) and b.get('quality') == 192 and b.get('uaStatusCode') == 0 for b in values('1', m))
              for m in MEMBERS))

    check('2 Uncertain Rpm keeps quality 192 and uaStatusCode 0x40000000 [scenario 2]',
          any(live(b, sha_a) and b.get('quality') == 192 and b.get('uaStatusCode') == 0x40000000 for b in values('2', 'Rpm')))
    check('2 Uncertain_LastUsableValue Temp has quality 500 [scenario 3]',
          any(live(b, sha_a) and b.get('quality') == 500 and b.get('uaStatusCode') == 0x40900000 for b in values('2', 'Temp')))
    check('3 Bad Running has quality 0 and uaStatusCode 0x80000000',
          any(b.get('quality') == 0 and b.get('uaStatusCode') == 0x80000000 for b in values('3', 'Running') if isinstance(b, dict)))

    p4 = [r for r in records if r['phase'] == '4']
    will = [i for i, r in enumerate(p4) if r['topic'] == BRIDGE and r['body'] == {'v': 1, 'online': False}]
    check('4 killed bridge: the broker publishes its Will online false [scenario 13]', will)
    after = p4[will[0] + 1:] if will else []
    check('4 restarted bridge reports A VERIFIED, online and ready in the same generation (certificate) [scenario 10]',
          any(r['topic'] == STATUS and isinstance(r['body'], dict) and ready(r['body'], 'VERIFIED', sha_a)
              and r['body'].get('generation') == gen1 for r in after))
    restart = {m: [b for b in values('4', m) if stale(b, 'BRIDGE_RESTART')] for m in MEMBERS}
    check('4 restarted bridge republishes every value STALE (BRIDGE_RESTART) in the same generation [scenario 10]',
          all(restart[m] and all(b.get('generation') == gen1 for b in restart[m]) for m in MEMBERS))
    check('4 the next DATA brings every value back to LIVE in the same generation',
          all(restart[m] and any(live(b, sha_a) and b.get('generation') == gen1
                                 for b in values('4', m)[values('4', m).index(restart[m][0]):])
              for m in MEMBERS))

    check('5 Muninn killed: status online false and every value STALE (NDEATH) [scenario 5]',
          any(s.get('online') is False for s in status('5'))
          and all(any(stale(b, 'NDEATH') for b in values('5', m)) for m in MEMBERS))

    s6 = [s for s in status('6') if s.get('online') is True and s.get('ready') is True]
    gen6 = s6[0]['generation'] if s6 else None
    check('6 restarted Muninn: the next bdSeq (its session store was empty at the start) and a new generation [scenario 14]',
          s6 and verified and verified[0].get('bdSeq') == 0 and s6[0].get('bdSeq') == 1 and gen6 != gen1)

    births7 = [r for r in recs('7', STATUS) if isinstance(r['body'], dict) and r['body'].get('online') is True
               and r['body'].get('generation') not in (None, gen6)]
    secret = recs('7', BASE + node + '/Secret')
    marked = [i for i, r in enumerate(secret) if stale(r['body'], 'NOT_IN_BIRTH')]
    cleared = [i for i, r in enumerate(secret) if r['body'] is EMPTY]
    check('7 Secret not refreshed by the new session: STALE (NOT_IN_BIRTH) in its earlier generation, then cleared [scenario 19]',
          marked and cleared and cleared[0] > marked[0] and secret[marked[0]]['body'].get('generation') == gen6)
    lo, hi = MARK_DEVICE if device else MARK_NODE
    timed = False
    if births7 and marked and cleared:
        t_birth, t_mark, t_clear = births7[0]['time'], secret[marked[0]]['time'], secret[cleared[0]]['time']
        if None not in (t_birth, t_mark, t_clear):
            timed = lo <= t_mark - t_birth <= hi and CLEAR[0] <= t_clear - t_mark <= CLEAR[1]
    check(f'7 Secret marked {lo}-{hi} s after the new birth and cleared {CLEAR[0]}-{CLEAR[1]} s after that', timed)
    check('7 Secret stays cleared for the rest of the phase',
          cleared and all(r['body'] is EMPTY for r in secret[cleared[0]:]))
    check('7 refreshed members are never marked NOT_IN_BIRTH',
          not any(stale(b, 'NOT_IN_BIRTH') for m in MEMBERS[:3] for b in values('7', m)))
    snapshot = {r['topic']: r['body'] for r in retained7 or [] if r['retained']}
    check('7 a new subscriber after the clear receives Rpm, Temp and Running but not Secret',
          retained7 is not None and BASE + node + '/Secret' not in snapshot
          and all(isinstance(snapshot.get(BASE + node + '/' + m), dict) for m in MEMBERS[:3]))

    p8 = [r for r in records if r['phase'] == '8']
    mismatch = [i for i, r in enumerate(p8) if r['topic'] == STATUS and isinstance(r['body'], dict)
                and r['body'].get('online') is True and r['body'].get('ready') is False
                and r['body'].get('definition', {}).get('result') == 'MISMATCH'
                and r['body']['definition'].get('observedSha256') == sha_b]
    check('8 definition B outside the allowed set: MISMATCH, online, not ready [scenario 15]', mismatch)
    gen8 = p8[mismatch[0]]['body'].get('generation') if mismatch else None
    check('8 earlier values STALE (DIGEST_MISMATCH) with the digest of A, no value of B published',
          all(any(stale(b, 'DIGEST_MISMATCH') and b.get('definitionSha256') == sha_a for b in values('8', m)) for m in MEMBERS[:3])
          and not any(isinstance(b, dict) and b.get('definitionSha256') == sha_b for m in MEMBERS for b in values('8', m)))
    check('8 no value is LIVE after the mismatch',
          mismatch and not any(r['topic'].startswith(BASE) and r['topic'] != STATUS and isinstance(r['body'], dict)
                               and r['body'].get('state') == 'LIVE' for r in p8[mismatch[0]:]))

    s9 = [s for s in status('9') if ready(s, 'VERIFIED', sha_a) and s.get('generation') not in (None, gen8)]
    gen9 = s9[0]['generation'] if s9 else None
    check('9 bridge allowing A and B: A is VERIFIED, online and ready in a new generation, values LIVE',
          s9 and all(any(live(b, sha_a) and b.get('generation') == gen9 for b in values('9', m)) for m in MEMBERS))
    s10 = [s for s in status('10') if ready(s, 'VERIFIED', sha_b) and s.get('generation') not in (None, gen9)]
    gen10 = s10[0]['generation'] if s10 else None
    check('10 rollout to B: VERIFIED, online and ready in a new generation, values LIVE with the digest of B [scenario 16]',
          s10 and all(any(live(b, sha_b) and b.get('generation') == gen10 for b in values('10', m)) for m in MEMBERS))
    check('9-10 no DIGEST_MISMATCH during the rollout',
          not any(stale(b, 'DIGEST_MISMATCH') for ph in ('9', '10') for m in MEMBERS for b in values(ph, m)))

    counters = [r['body'] for r in records if r['topic'] == STATUS and isinstance(r['body'], dict)]
    check('every status reports seqGaps, rejectedSamples, notInBirth, dataWithoutBirth and malformedMessages 0',
          counters and all(s.get('counters') == {'seqGaps': 0, 'rejectedSamples': 0, 'notInBirth': 0, 'dataWithoutBirth': 0, 'malformedMessages': 0} for s in counters))

    allowed = {BASE + node + '/' + m for m in MEMBERS} | {STATUS, BRIDGE}
    topics = {r['topic'] for r in records}
    check(f'every recorded topic is a member under {node}, the edge status or the bridge status',
          any(t.startswith(BASE + node + '/') for t in topics) and topics <= allowed)
    return results


def main(argv):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument('log')
    ap.add_argument('sha_a')
    ap.add_argument('sha_b')
    ap.add_argument('device', nargs='?')
    ap.add_argument('--retained-7', dest='retained7')
    a = ap.parse_args(argv)
    results = judge(load(a.log), a.sha_a, a.sha_b, a.device, load(a.retained7) if a.retained7 else None)
    for name, ok in results:
        print(('PASS ' if ok else 'FAIL ') + name)
    failed = sum(1 for _, ok in results if not ok)
    print(f'{failed} failed')
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
