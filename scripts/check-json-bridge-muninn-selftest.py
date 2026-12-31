"""Show that scripts/check-json-bridge-muninn.py fails on tampered records.

usage: python scripts/check-json-bridge-muninn-selftest.py <uns.log> <sha256 of A> <sha256 of B> [<device>]
                                                           --retained-7 <file>

Takes a record that passes every check, applies one tampering at a time and requires the named
check to fail. Exits 1 if the record does not pass or if any tampering goes unnoticed.
"""
import argparse
import copy
import importlib.util
import os
import sys

spec = importlib.util.spec_from_file_location(
    'checker', os.path.join(os.path.dirname(os.path.abspath(__file__)), 'check-json-bridge-muninn.py'))
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)
BASE, STATUS = checker.BASE, checker.STATUS


def first(records, pred):
    return next(r for r in records if pred(r))


def secret_events(records, node):
    secret = [r for r in records if r['phase'] == '7' and r['topic'] == BASE + node + '/Secret']
    mark = first(secret, lambda r: isinstance(r['body'], dict) and r['body'].get('staleReason') == 'NOT_IN_BIRTH')
    clear = first(secret, lambda r: r['body'] is checker.EMPTY)
    return mark, clear


def early_clear(recs, ret, node):
    mark, clear = secret_events(recs, node)
    clear['time'] = mark['time'] + 5


def clear_as_null(recs, ret, node):
    secret_events(recs, node)[1]['body'] = None


def secret_live_again(recs, ret, node):
    _, clear = secret_events(recs, node)
    live = copy.deepcopy(first(recs, lambda r: r['topic'] == BASE + node + '/Secret'
                               and isinstance(r['body'], dict) and r['body'].get('state') == 'LIVE'))
    live.update(phase='7', time=clear['time'] + 1)
    recs.insert(recs.index(clear) + 1, live)


def secret_retained(recs, ret, node):
    ret.append({'time': None, 'phase': '0', 'topic': BASE + node + '/Secret', 'retained': True,
                'body': {'v': 1, 'state': 'LIVE'}})


def other_edge(recs, ret, node):
    r = copy.deepcopy(first(recs, lambda r: r['topic'] == BASE + node + '/Rpm'))
    r['topic'] = 'uns/v1/Line1/other-edge/' + node + '/Rpm'
    recs.append(r)


def live_while_refused(recs, ret, node):
    last8 = max(i for i, r in enumerate(recs) if r['phase'] == '8')
    recs.insert(last8 + 1, {'time': recs[last8]['time'], 'phase': '8', 'topic': BASE + node + '/Rpm',
                            'retained': False, 'body': {'v': 1, 'state': 'LIVE', 'value': 1.0}})


def a_wrong_in_9(recs, ret, node):
    for r in recs:
        if r['phase'] == '9' and r['topic'] == STATUS:
            r['body']['definition']['result'] = 'WRONG'


def b_offline_in_10(recs, ret, node):
    for r in recs:
        if r['phase'] == '10' and r['topic'] == STATUS:
            r['body']['online'] = False


def no_recovery(recs, ret, node):
    recs[:] = [r for r in recs if not (r['phase'] == '4' and isinstance(r['body'], dict) and r['body'].get('state') == 'LIVE')]


def no_certificate(recs, ret, node):
    for r in recs:
        if r['phase'] == '4' and r['topic'] == STATUS:
            r['body']['ready'] = False


def bdseq_repeated(recs, ret, node):
    for r in recs:
        if r['phase'] == '6' and isinstance(r['body'], dict) and 'bdSeq' in r['body']:
            r['body']['bdSeq'] = 0


TAMPERINGS = [
    ('Secret cleared 5 s after it was marked', early_clear, '7 Secret marked'),
    ('Secret cleared with JSON null instead of an empty payload', clear_as_null, '7 Secret not refreshed'),
    ('Secret LIVE again after the clear', secret_live_again, '7 Secret stays cleared'),
    ('Secret still retained for a new subscriber', secret_retained, '7 a new subscriber'),
    ('a value published under another edge', other_edge, 'every recorded topic'),
    ('a LIVE value without a digest while B is refused', live_while_refused, '8 no value is LIVE'),
    ('A not VERIFIED after the restart allowing A and B', a_wrong_in_9, '9 bridge allowing'),
    ('B offline during the rollout', b_offline_in_10, '10 rollout to B'),
    ('no value LIVE again after the bridge restart', no_recovery, '4 the next DATA'),
    ('the restarted bridge never ready (no certificate)', no_certificate, '4 restarted bridge reports'),
    ('bdSeq 0 again after the Muninn restart', bdseq_repeated, '6 restarted Muninn'),
]


def main(argv):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument('log')
    ap.add_argument('sha_a')
    ap.add_argument('sha_b')
    ap.add_argument('device', nargs='?')
    ap.add_argument('--retained-7', dest='retained7', required=True)
    a = ap.parse_args(argv)
    records, retained = checker.load(a.log), checker.load(a.retained7)
    node = a.device or '_node'

    def failed(recs, ret, device):
        return [name for name, ok in checker.judge(recs, a.sha_a, a.sha_b, device, ret) if not ok]

    base = failed(records, retained, a.device)
    if base:
        print('selftest: the record itself fails: ' + '; '.join(base))
        return 1
    missed = []
    for label, tamper, expected in TAMPERINGS:
        recs, ret = copy.deepcopy(records), copy.deepcopy(retained)
        tamper(recs, ret, node)
        names = failed(recs, ret, a.device)
        ok = any(n.startswith(expected) for n in names)
        print(('caught ' if ok else 'MISSED ') + label + (f' ({len(names)} failed)' if ok else ''))
        if not ok:
            missed.append(label)
    other = None if a.device else 'synthetic-site:record-line-a'
    names = failed(records, retained, other)
    ok = len(names) > 0
    print(('caught ' if ok else 'MISSED ') + 'the record judged as the other path' + (f' ({len(names)} failed)' if ok else ''))
    if not ok:
        missed.append('other path')
    print(f'selftest: {len(TAMPERINGS) + 1 - len(missed)} of {len(TAMPERINGS) + 1} tamperings caught')
    return 1 if missed else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
