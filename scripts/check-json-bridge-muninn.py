"""Judge the UNS output recorded by scripts/run-json-bridge-muninn-gate.sh.

usage: python scripts/check-json-bridge-muninn.py <uns.log> <sha256 of A> <sha256 of B> [<device>]

Without <device> the values are expected on the node (`_node`); with it (the gate's --device run)
on that Sparkplug device, and nowhere else.

Each log line is `<time> r=<retained> <topic> <payload>`; `gate/phase <n>` lines split it into
phases. Prints one PASS or FAIL line per check and exits 1 if any check fails.
"""
import json
import re
import sys

BASE = 'uns/v1/Line1/recipe-edge/'
MEMBERS = ('Rpm', 'Temp', 'Running', 'Secret')


def load(path):
    phases, current = {}, '0'
    for line in open(path, encoding='utf-8', errors='replace'):
        m = re.match(r'(\S+) r=(\d) (\S+) ?(.*)$', line.rstrip('\n'))
        if not m:
            continue
        _, retained, topic, payload = m.groups()
        if topic == 'gate/phase':
            current = payload.strip()
            continue
        try:
            body = json.loads(payload) if payload else None
        except ValueError:
            body = payload
        phases.setdefault(current, []).append((topic, retained == '1', body))
    return phases


def main():
    log, sha_a, sha_b = sys.argv[1:4]
    node = sys.argv[4] if len(sys.argv) > 4 else '_node'
    p = load(log)
    failures = []

    def check(name, ok):
        print(('PASS ' if ok else 'FAIL ') + name)
        if not ok:
            failures.append(name)

    def status(ph):
        return [b for t, _, b in p.get(ph, []) if t == BASE + '_status/state' and isinstance(b, dict)]

    def values(ph, member):
        return [b for t, _, b in p.get(ph, []) if t == BASE + node + '/' + member]

    def live(b, sha):
        return isinstance(b, dict) and b.get('state') == 'LIVE' and b.get('definitionSha256') == sha

    def stale(b, reason):
        return isinstance(b, dict) and b.get('state') == 'STALE' and b.get('staleReason') == reason

    s1 = status('1')
    verified = [s for s in s1 if s.get('online') is True and s.get('ready') is True
                and s.get('definition', {}).get('result') == 'VERIFIED'
                and s['definition'].get('observedSha256') == sha_a and s['definition'].get('allowed') == [sha_a]
                and s['definition'].get('ref') == 'Line1-Mixer' and s['definition'].get('version') == '1.0.0']
    check('1 governed birth of A is VERIFIED, online and ready', bool(verified))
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

    p4 = p.get('4', [])
    will = [i for i, (t, _, b) in enumerate(p4) if t == 'uns/v1/_bridge/gate-bridge' and b == {'v': 1, 'online': False}]
    check('4 killed bridge: the broker publishes its Will online false [scenario 13]', bool(will))
    restart = {m: [b for b in values('4', m) if stale(b, 'BRIDGE_RESTART')] for m in MEMBERS}
    check('4 restarted bridge republishes every value STALE (BRIDGE_RESTART) in the same generation [scenario 10]',
          all(restart[m] and all(b.get('generation') == gen1 for b in restart[m]) for m in MEMBERS))
    check('4 the next DATA brings every value back to LIVE in the same generation',
          all(any(live(b, sha_a) and b.get('generation') == gen1 for b in values('4', m)[values('4', m).index(restart[m][0]):])
              for m in MEMBERS if restart[m]))

    check('5 Muninn killed: status online false and every value STALE (NDEATH) [scenario 5]',
          any(s.get('online') is False for s in status('5'))
          and all(any(stale(b, 'NDEATH') for b in values('5', m)) for m in MEMBERS))

    s6 = [s for s in status('6') if s.get('online') is True and s.get('ready') is True]
    gen6 = s6[0]['generation'] if s6 else None
    check('6 restarted Muninn: bdSeq 0 again and a new generation [scenario 14]',
          bool(s6) and verified and s6[0].get('bdSeq') == 0 and verified[0].get('bdSeq') == 0 and gen6 != gen1)

    secret = values('7', 'Secret')
    marked = [i for i, b in enumerate(secret) if stale(b, 'NOT_IN_BIRTH')]
    cleared = [i for i, b in enumerate(secret) if b is None or b == '']
    check('7 Secret not refreshed by the new session: STALE (NOT_IN_BIRTH) in its earlier generation, then cleared [scenario 19]',
          bool(marked) and bool(cleared) and cleared[0] > marked[0] and secret[marked[0]].get('generation') == gen6)
    check('7 refreshed members are never marked NOT_IN_BIRTH',
          not any(stale(b, 'NOT_IN_BIRTH') for m in MEMBERS[:3] for b in values('7', m)))

    s8 = status('8')
    check('8 definition B outside the allowed set: MISMATCH, online, not ready [scenario 15]',
          any(s.get('online') is True and s.get('ready') is False and s.get('definition', {}).get('result') == 'MISMATCH'
              and s['definition'].get('observedSha256') == sha_b for s in s8))
    check('8 earlier values STALE (DIGEST_MISMATCH) with the digest of A, no value of B published',
          all(any(stale(b, 'DIGEST_MISMATCH') and b.get('definitionSha256') == sha_a for b in values('8', m)) for m in MEMBERS[:3])
          and not any(isinstance(b, dict) and b.get('definitionSha256') == sha_b for m in MEMBERS for b in values('8', m)))

    check('9 bridge allowing A and B: A is VERIFIED and LIVE',
          any(s.get('ready') is True and s.get('definition', {}).get('observedSha256') == sha_a for s in status('9'))
          and all(any(live(b, sha_a) for b in values('9', m)) for m in MEMBERS))
    check('10 rollout to B: VERIFIED and LIVE with the digest of B [scenario 16]',
          any(s.get('ready') is True and s.get('definition', {}).get('result') == 'VERIFIED'
              and s['definition'].get('observedSha256') == sha_b for s in status('10'))
          and all(any(live(b, sha_b) for b in values('10', m)) for m in MEMBERS))
    check('9-10 no DIGEST_MISMATCH during the rollout',
          not any(stale(b, 'DIGEST_MISMATCH') for ph in ('9', '10') for m in MEMBERS for b in values(ph, m)))

    counters = [s for ph in p for s in status(ph)]
    check('every status reports seqGaps, rejectedSamples and notInBirth 0',
          bool(counters) and all(s.get('counters') == {'seqGaps': 0, 'rejectedSamples': 0, 'notInBirth': 0} for s in counters))

    value_topics = {t for ph in p for t, _, _ in p[ph] if t.startswith(BASE) and not t.startswith(BASE + '_status/')}
    check(f'every value topic is under {node} and no other device',
          bool(value_topics) and all(t.startswith(BASE + node + '/') for t in value_topics))

    print(f'{len(failures)} failed')
    return 1 if failures else 0


if __name__ == '__main__':
    sys.exit(main())
