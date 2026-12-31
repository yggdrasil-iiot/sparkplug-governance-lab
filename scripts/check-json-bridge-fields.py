"""Compare the JSON bridge output with its Sparkplug input, and judge the session recovery phases.

usage: python scripts/check-json-bridge-fields.py <uns.log> <spb.log> [--device <device>]
                                                  --retained-12 <file> --retained-14 <file>
       python scripts/check-json-bridge-fields.py --selftest <same arguments>
       python scripts/check-json-bridge-fields.py --ndeath <bdSeq>    # writes an NDEATH payload to stdout

Both logs come from scripts/run-json-bridge-muninn-gate.sh: uns.log holds the bridge output
(`<time> r=<retained> <topic> <payload>`), spb.log the Sparkplug messages Muninn published
(`<time> r=<retained> <topic> <payload in hex>`); `gate/phase <n>` lines split both into phases.

Field comparison (all phases): every LIVE value message that carries a seq is joined to the
Sparkplug sample it came from (same generation, device or `_node`, seq and metric name; the latest
such sample received before it). Value and datatype, sourceTime and serverTime, quality and
uaStatusCode, missing_reason (Q-wire v1), generation, seq and definitionSha256 must equal the sample
and its session; every _status bdSeq must equal the bdSeq of its generation's NBIRTH. A metadata
field the input does not carry must be absent from the output: the judge reports it as MISSING
and fails if the bridge made one up. Fields the v1 value message does not carry at all are listed as MISSING too.

Session recovery (phases 11-14): Muninn with a Primary Host births (bdSeq n), the host goes
offline (NDEATH, reconnect with bdSeq n+1, no birth), comes back (new NBIRTH, bdSeq n+1), and the gate
then publishes a late NDEATH with bdSeq n. Old values must be STALE until a sample of the new
session arrives, and the late NDEATH must leave the new session alone.

Prints one PASS or FAIL line per check and exits 1 if any fails. --selftest applies tamperings
to copies of a passing record, one at a time, and exits 1 unless each makes its check fail.
"""
import argparse
import copy
import hashlib
import importlib.util
import os
import re
import struct
import sys
import time as _time

spec = importlib.util.spec_from_file_location(
    'checker', os.path.join(os.path.dirname(os.path.abspath(__file__)), 'check-json-bridge-muninn.py'))
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)

GROUP, EDGE = 'Line1', 'recipe-edge'
BASE, STATUS = checker.BASE, checker.STATUS
MEMBERS = checker.MEMBERS
SPB = 'spBv1.0/' + GROUP + '/'
CONTRACT_FIELDS = {'v', 'value', 'missing_reason', 'datatype', 'sourceTime', 'serverTime', 'quality', 'uaStatusCode',
                   'state', 'staleReason', 'generation', 'seq', 'definitionSha256'}
# Sparkplug datatype code -> the name the bridge writes as datatype
DATATYPES = {1: 'Int8', 2: 'Int16', 3: 'Int32', 4: 'Int64', 5: 'UInt8', 6: 'UInt16', 7: 'UInt32', 8: 'UInt64',
             9: 'Float', 10: 'Double', 11: 'Boolean', 12: 'String', 13: 'DateTime', 14: 'Text', 15: 'UUID'}
# Output field, Sparkplug source; None for the metric timestamp
METADATA = (('sourceTime', None), ('serverTime', 'ua_server_timestamp'), ('quality', 'Quality'),
            ('uaStatusCode', 'ua_statuscode'), ('missing_reason', 'missing_reason'))
# Sparkplug or OPC UA information the v1 value message has no field for
NOT_CARRIED = (
    ('payload send time', 'every Sparkplug message carries it; the v1 value message has no field for it'),
    ('bdSeq', 'carried by NBIRTH and NDEATH; the bridge reports it in _status only, not in value messages'),
    ('OPC UA source and server picoseconds', 'not in the Sparkplug input (Muninn sends milliseconds), so unknown here'),
)


# --- minimal protobuf reader and writer for Sparkplug B payloads ---------------------------------------------

def _varint(b, i):
    shift = value = 0
    while True:
        c = b[i]
        i += 1
        value |= (c & 0x7F) << shift
        if c < 0x80:
            return value, i
        shift += 7


def _fields(b):
    i = 0
    while i < len(b):
        key, i = _varint(b, i)
        num, wire = key >> 3, key & 7
        if wire == 0:
            v, i = _varint(b, i)
        elif wire == 1:
            v, i = b[i:i + 8], i + 8
        elif wire == 2:
            n, i = _varint(b, i)
            v, i = b[i:i + n], i + n
        elif wire == 5:
            v, i = b[i:i + 4], i + 4
        else:
            raise ValueError(f'wire type {wire}')
        yield num, wire, v


def _signed(v, bits):
    v &= (1 << bits) - 1
    return v - (1 << bits) if v >> (bits - 1) else v


def _typed(datatype, ints, f32, f64, boolean, text):
    """The value of a metric or property field set, read as its Sparkplug datatype."""
    if datatype in (1, 2, 3):
        return _signed(ints, 32) if ints is not None else None
    if datatype == 4:
        return _signed(ints, 64) if ints is not None else None
    if datatype in (5, 6, 7, 8, 13):
        return ints
    if datatype == 9:
        return struct.unpack('<f', f32)[0] if f32 is not None else None
    if datatype == 10:
        return struct.unpack('<d', f64)[0] if f64 is not None else None
    if datatype == 11:
        return bool(boolean) if boolean is not None else None
    if datatype in (12, 14, 15):
        return text
    return None


def _property_set(b):
    keys, values = [], []
    for num, _, v in _fields(b):
        if num == 1:
            keys.append(v.decode('utf-8'))
        elif num == 2:
            p = {'type': None, 'null': False}
            ints = f32 = f64 = boolean = text = None
            for n, _, x in _fields(v):
                if n == 1: p['type'] = x
                elif n == 2: p['null'] = bool(x)
                elif n in (3, 4): ints = x
                elif n == 5: f32 = x
                elif n == 6: f64 = x
                elif n == 7: boolean = x
                elif n == 8: text = x.decode('utf-8')
            p['value'] = None if p['null'] else _typed(p['type'], ints, f32, f64, boolean, text)
            values.append(p)
    return dict(zip(keys, values))


def decode(b):
    """Sparkplug B payload -> {'timestamp', 'seq', 'metrics': [ {name, timestamp, datatype, null, value, raw, properties} ]}."""
    out = {'timestamp': None, 'seq': None, 'metrics': []}
    for num, _, v in _fields(b):
        if num == 1:
            out['timestamp'] = v
        elif num == 3:
            out['seq'] = v
        elif num == 2:
            m = {'name': None, 'timestamp': None, 'datatype': None, 'null': False, 'properties': {},
                 'historical': False, 'raw': None}
            ints = f32 = f64 = boolean = text = None
            for n, _, x in _fields(v):
                if n == 1: m['name'] = x.decode('utf-8')
                elif n == 3: m['timestamp'] = x
                elif n == 4: m['datatype'] = x
                elif n == 5: m['historical'] = bool(x)
                elif n == 7: m['null'] = bool(x)
                elif n == 9: m['properties'] = _property_set(x)
                elif n in (10, 11): ints = x
                elif n == 12: f32 = x
                elif n == 13: f64 = x
                elif n == 14: boolean = x
                elif n == 15: text = x.decode('utf-8')
                elif n == 16: m['raw'] = x
            m['value'] = None if m['null'] else _typed(m['datatype'], ints, f32, f64, boolean, text)
            out['metrics'].append(m)
    return out


def _enc_varint(v):
    out = bytearray()
    while True:
        c = v & 0x7F
        v >>= 7
        out.append(c | (0x80 if v else 0))
        if not v:
            return bytes(out)


def _field(num, wire, payload):
    key = _enc_varint(num << 3 | wire)
    return key + (_enc_varint(len(payload)) + payload if wire == 2 else payload)


def ndeath(bd_seq):
    """An NDEATH payload: send time and the bdSeq metric (Int64), no seq, as Sparkplug 3.0 has it."""
    metric = _field(1, 2, b'bdSeq') + _field(4, 0, _enc_varint(4)) + _field(11, 0, _enc_varint(bd_seq))
    return _field(1, 0, _enc_varint(int(_time.time() * 1000))) + _field(2, 2, metric)


# --- records -----------------------------------------------------------------------------------------------

def load_spb(path):
    """Sparkplug records in arrival order: time, phase, topic, type, device ('_node' for node messages), payload."""
    records, current, errors = [], '0', []
    for line in open(path, encoding='utf-8', errors='replace'):
        m = re.match(r'(\S+) r=(\d) (\S+) ?([0-9a-fA-F]*)\s*$', line.rstrip('\r\n'))
        if not m:
            continue
        stamp, retained, topic, hexed = m.groups()
        raw = bytes.fromhex(hexed)
        if topic == 'gate/phase':
            current = raw.decode('utf-8', 'replace').strip()
            continue
        if not topic.startswith(SPB):
            continue
        parts = topic.split('/')
        if len(parts) < 4 or parts[3] != EDGE:
            continue
        try:
            payload = decode(raw)
        except (ValueError, IndexError, struct.error) as e:
            errors.append(f'{topic}: {e}')
            continue
        records.append({'time': checker.parse_time(stamp), 'phase': current, 'topic': topic, 'type': parts[2],
                        'device': parts[4] if len(parts) > 4 else '_node', 'retained': retained == '1',
                        'payload': payload})
    return records, errors


def sessions_of(spb):
    """Generation -> NBIRTH facts, and the samples (DBIRTH, NDATA, DDATA) of each generation."""
    sessions, samples, gen = {}, [], None
    for r in spb:
        p = r['payload']
        if r['type'] == 'NBIRTH':
            gen = f"{EDGE}@{p['timestamp']}" if p['timestamp'] is not None else None
            facts = {'bdSeq': None, 'definitionSha256': None, 'phase': r['phase']}
            for m in p['metrics']:
                if m['name'] == 'bdSeq':
                    facts['bdSeq'] = m['value']
                elif m['name'] == 'governed_definition' and m['raw'] is not None:
                    facts['definitionSha256'] = hashlib.sha256(m['raw']).hexdigest()
            sessions[gen] = facts
        elif r['type'] in ('DBIRTH', 'NDATA', 'DDATA') and gen is not None:
            samples.append({'gen': gen, 'device': r['device'], 'seq': p['seq'], 'time': r['time'], 'phase': r['phase'],
                            'metrics': {m['name']: m for m in p['metrics'] if m['name']}})
    return sessions, samples


def same_value(datatype, sample, out):
    if sample is None:
        return out is None
    if datatype == 9 and isinstance(out, (int, float)) and not isinstance(out, bool):
        return struct.unpack('<f', struct.pack('<f', out))[0] == sample
    if datatype in (9, 10) and isinstance(sample, float) and (sample != sample or sample in (float('inf'), float('-inf'))):
        return out == ('NaN' if sample != sample else 'Infinity' if sample > 0 else '-Infinity')
    if isinstance(sample, int) and not isinstance(sample, bool) and abs(sample) > 2 ** 53:
        return out == str(sample)
    return type(out) is type(sample) and out == sample if isinstance(sample, bool) else out == sample


# --- judge -------------------------------------------------------------------------------------------------

def judge(uns, spb, device=None, retained12=None, retained14=None, decode_errors=(), report=None):
    node = device or '_node'
    results = []
    report = report if report is not None else []

    def check(name, ok):
        results.append((name, bool(ok)))

    sessions, samples = sessions_of(spb)
    mine = [s for s in samples if s['device'] == node]
    check(f'Sparkplug input recorded and decoded: {len(sessions)} NBIRTH, {len(mine)} samples on {node}, '
          f'{len(decode_errors)} undecodable', sessions and mine and not decode_errors)

    first = [r for r in spb if r['phase'] == '1']
    if device:
        first_ok = (any(r['type'] == 'NBIRTH' for r in first)
                    and any(r['type'] == 'DBIRTH' and r['device'] == device for r in first)
                    and any(r['type'] == 'DDATA' and r['device'] == device for r in first)
                    and not any(r['type'] == 'NDATA' for r in first))
        check(f'1 first start from the empty work dir: NBIRTH, then DBIRTH and DDATA of {device}', first_ok)
    else:
        first_ok = (any(r['type'] == 'NBIRTH' for r in first) and any(r['type'] == 'NDATA' for r in first)
                    and not any(r['type'] in ('DBIRTH', 'DDATA') for r in first))
        check('1 first start from the empty work dir: NBIRTH, then NDATA on the node', first_ok)

    # join every LIVE value message with a seq to its sample
    joined, unjoined, per_member = [], [], {m: 0 for m in MEMBERS}
    for r in uns:
        b = r['body']
        if not r['topic'].startswith(BASE) or r['topic'] == STATUS or not isinstance(b, dict):
            continue
        if b.get('state') != 'LIVE' or b.get('seq') is None:
            continue
        dev, _, member = r['topic'][len(BASE):].partition('/')
        cands = [s for s in samples if s['gen'] == b.get('generation') and s['device'] == dev and s['seq'] == b['seq']
                 and member in s['metrics'] and (r['time'] is None or s['time'] is None or s['time'] <= r['time'] + 1)]
        if not cands:
            unjoined.append(r)
            continue
        joined.append((r, cands[-1], cands[-1]['metrics'][member]))
        if dev == node and member in per_member:
            per_member[member] += 1
    check(f'{node}: every LIVE value with a seq is joined to its Sparkplug sample ({len(joined)} joined, '
          f'{len(unjoined)} unjoined; per member {per_member})',
          joined and not unjoined and all(per_member.values()))

    bad_value = [r for r, s, m in joined
                 if r['body'].get('datatype') != DATATYPES.get(m['datatype']) or not same_value(m['datatype'], m['value'], r['body'].get('value'))]
    check(f'value and datatype equal the sample ({len(bad_value)} differ)', joined and not bad_value)

    def meta(m, source):
        if source is None:
            return m['timestamp']
        p = m['properties'].get(source)
        return None if p is None else p['value']

    counts = {f: [0, 0] for f, _ in METADATA}   # input present, output present
    bad_time, bad_quality = [], []
    for r, s, m in joined:
        for f, source in METADATA:
            want, have = meta(m, source), r['body'].get(f)
            counts[f][0] += want is not None
            counts[f][1] += f in r['body']
            ok = (f not in r['body']) if want is None else have == want
            if not ok:
                (bad_time if f in ('sourceTime', 'serverTime') else bad_quality).append((f, r['topic'], want, have))
    check(f'sourceTime and serverTime equal the metric timestamp and ua_server_timestamp, absent when the input has '
          f'none ({len(bad_time)} differ or made up)', joined and not bad_time)
    check(f'quality and uaStatusCode equal the Quality and ua_statuscode properties, and missing_reason the Q-wire '
          f'missing_reason property, absent when the input has none '
          f'({len(bad_quality)} differ or made up)', joined and not bad_quality)
    for f, source in METADATA:
        inp, out = counts[f]
        label = source or 'metric timestamp'
        if inp == 0:
            report.append(f'MISSING {f}: the Sparkplug input carried no {label} on any of {len(joined)} joined samples; '
                          f'the output carried it {out} times (reported missing, not synthesized)')
        elif inp < len(joined):
            report.append(f'MISSING {f}: the input carried {label} on {inp} of {len(joined)} joined samples; the output '
                          f'carried it {out} times')
        else:
            report.append(f'CARRIED {f}: from {label} on all {len(joined)} joined samples')
    for what, why in NOT_CARRIED:
        report.append(f'MISSING {what}: {why}')

    bad_session = [r for r, s, m in joined
                   if r['body'].get('generation') != s['gen'] or r['body'].get('seq') != s['seq']
                   or r['body'].get('definitionSha256') != sessions.get(s['gen'], {}).get('definitionSha256')]
    check(f'generation, seq and definitionSha256 equal the session (NBIRTH timestamp, sample seq, SHA-256 of '
          f'governed_definition; {len(bad_session)} differ)', joined and not bad_session)

    statuses = [r['body'] for r in uns if r['topic'] == STATUS and isinstance(r['body'], dict) and 'bdSeq' in r['body']]
    bad_bd = [s for s in statuses if s.get('generation') not in sessions
              or sessions[s['generation']]['bdSeq'] != s['bdSeq']]
    check(f'every _status bdSeq equals the bdSeq of its generation\'s NBIRTH ({len(statuses)} statuses, '
          f'{len(bad_bd)} differ)', statuses and not bad_bd)

    extra = sorted({k for r in uns if r['topic'].startswith(BASE) and r['topic'] != STATUS and isinstance(r['body'], dict)
                    for k in r['body'] if k not in CONTRACT_FIELDS})
    check(f'value messages carry only contract v1 fields (extra: {extra})', not extra)

    results.extend(recovery(uns, spb, node, retained12, retained14))
    return results


def recovery(uns, spb, node, retained12, retained14):
    results = []

    def check(name, ok):
        results.append((name, bool(ok)))

    def recs(ph, topic=None):
        return [r for r in uns if r['phase'] == ph and (topic is None or r['topic'] == topic)]

    def status(ph):
        return [r['body'] for r in recs(ph, STATUS) if isinstance(r['body'], dict)]

    def values(ph, member):
        return [r['body'] for r in recs(ph, BASE + node + '/' + member) if isinstance(r['body'], dict)]

    def spb_bd(ph, kind):
        return [m['value'] for r in spb if r['phase'] == ph and r['type'] == kind
                for m in r['payload']['metrics'] if m['name'] == 'bdSeq']

    births11 = spb_bd('11', 'NBIRTH')
    old = births11[0] if len(births11) == 1 else None   # n: Muninn goes on counting over its restarts
    new = None if old is None else (old + 1) % 256
    up11 = [s for s in status('11') if s.get('online') is True and s.get('ready') is True
            and old is not None and s.get('bdSeq') == old]
    gen11 = up11[0].get('generation') if up11 else None
    check('11 primary-host session: one NBIRTH, status online and ready with its bdSeq, every member LIVE '
          'in its generation',
          up11
          and all(any(b.get('state') == 'LIVE' and b.get('generation') == gen11 for b in values('11', m)) for m in MEMBERS))

    p12 = recs('12')
    death = [i for i, r in enumerate(p12) if r['topic'] == STATUS and isinstance(r['body'], dict)
             and r['body'].get('online') is False]
    check('12 host offline: NDEATH with the bdSeq of the birth on the broker, status online false, every member STALE (NDEATH) '
          'in the earlier generation',
          death and spb_bd('12', 'NDEATH') == [old] and not [r for r in spb if r['phase'] == '12' and r['type'] == 'NBIRTH']
          and all(any(b.get('state') == 'STALE' and b.get('staleReason') == 'NDEATH' and b.get('generation') == gen11
                      for b in values('12', m)) for m in MEMBERS))
    after_death = p12[death[0]:] if death else []
    snap = {r['topic']: r['body'] for r in retained12 or [] if r['retained']}
    check('12 no member LIVE between the NDEATH and the new birth; a new subscriber receives every member STALE '
          '(NDEATH) and the status online false',
          death and not any(isinstance(r['body'], dict) and r['body'].get('state') == 'LIVE' for r in after_death)
          and isinstance(snap.get(STATUS), dict) and snap[STATUS].get('online') is False
          and all(isinstance(snap.get(BASE + node + '/' + m), dict)
                  and snap[BASE + node + '/' + m].get('state') == 'STALE'
                  and snap[BASE + node + '/' + m].get('staleReason') == 'NDEATH' for m in MEMBERS))

    up13 = [s for s in status('13') if s.get('online') is True and s.get('ready') is True and s.get('bdSeq') == new
            and s.get('generation') not in (None, gen11)]
    gen13 = up13[0].get('generation') if up13 else None
    check('13 new NBIRTH with the next bdSeq: status online and ready with it in a new generation',
          up11 and up13 and spb_bd('13', 'NBIRTH') == [new])

    ordered = [r for r in uns if r['phase'] in ('12', '13', '14')]
    start = next((i for i, r in enumerate(ordered) if r['phase'] == '12' and r['topic'] == STATUS
                  and isinstance(r['body'], dict) and r['body'].get('online') is False), None)
    held = start is not None and gen13 is not None
    for m in MEMBERS:
        if not held:
            break
        seq = [r['body'] for r in ordered[start:] if r['topic'] == BASE + node + '/' + m and isinstance(r['body'], dict)]
        firsts = [i for i, b in enumerate(seq) if b.get('state') == 'LIVE' and b.get('generation') == gen13]
        held = (bool(firsts) and all(b.get('state') == 'STALE' for b in seq[:firsts[0]])
                and not any(b.get('state') == 'LIVE' and b.get('generation') != gen13 for b in seq))
    check('13 every member stays STALE until its first sample of the new generation; no LIVE value of an earlier '
          'generation after the NDEATH', held)
    check('13 every member LIVE in the new generation after the new sample',
          gen13 and all(any(b.get('state') == 'LIVE' and b.get('generation') == gen13 for b in values('13', m))
                        for m in MEMBERS))

    late = [r for r in spb if r['phase'] == '14' and r['type'] == 'NDEATH']
    check('14 the late NDEATH with the bdSeq of the session before reached the broker after the new samples',
          late and [m['value'] for r in late for m in r['payload']['metrics'] if m['name'] == 'bdSeq'] == [old])
    s14 = status('14')
    check('14 after the late NDEATH: no status online false, no member STALE, members LIVE in the new generation, '
          'status bdSeq unchanged',
          late and gen13 and not any(s.get('online') is not True or s.get('bdSeq') != new for s in s14)
          and not any(b.get('state') != 'LIVE' or b.get('generation') != gen13 for m in MEMBERS for b in values('14', m))
          and all(values('14', m) for m in MEMBERS))
    snap = {r['topic']: r['body'] for r in retained14 or [] if r['retained']}
    check('14 a new subscriber receives the status online with the bdSeq of the new birth and every member LIVE in the new generation',
          gen13 and isinstance(snap.get(STATUS), dict) and snap[STATUS].get('online') is True
          and snap[STATUS].get('bdSeq') == new and snap[STATUS].get('generation') == gen13
          and all(isinstance(snap.get(BASE + node + '/' + m), dict) and snap[BASE + node + '/' + m].get('state') == 'LIVE'
                  and snap[BASE + node + '/' + m].get('generation') == gen13 for m in MEMBERS))
    return results


# --- selftest ----------------------------------------------------------------------------------------------

def _first_joined(uns, node, member='Rpm', phase='1'):
    return next(r for r in uns if r['phase'] == phase and r['topic'] == BASE + node + '/' + member
                and isinstance(r['body'], dict) and r['body'].get('state') == 'LIVE' and r['body'].get('seq') is not None)


def t_value(d):
    b = _first_joined(d['uns'], d['node'])['body']
    b['value'] = (b['value'] or 0) + 1


def t_source_time(d):
    b = _first_joined(d['uns'], d['node'])['body']
    b['sourceTime'] = b.get('sourceTime', 0) + 1


def t_server_time(d):
    b = _first_joined(d['uns'], d['node'], 'Temp')['body']
    b['serverTime'] = b.get('serverTime', 0) + 1


def t_quality(d):
    b = _first_joined(d['uns'], d['node'])['body']
    b['quality'] = 500 if b.get('quality') != 500 else 192


def t_generation(d):
    _first_joined(d['uns'], d['node'])['body']['definitionSha256'] = '0' * 64


def t_bdseq(d):
    next(r for r in d['uns'] if r['phase'] == '1' and r['topic'] == STATUS and 'bdSeq' in r['body'])['body']['bdSeq'] = 7


def t_extra(d):
    _first_joined(d['uns'], d['node'])['body']['confidence'] = 1


def t_no_first_data(d):
    d['spb'][:] = [r for r in d['spb'] if not (r['phase'] == '1' and r['type'] in ('NDATA', 'DDATA'))]


def t_old_live(d):
    old = copy.deepcopy(_first_joined(d['uns'], d['node'], 'Rpm', '11'))
    i = next(i for i, r in enumerate(d['uns']) if r['phase'] == '13')
    old['phase'] = '13'
    d['uns'].insert(i, old)


def t_no_late(d):
    d['spb'][:] = [r for r in d['spb'] if not (r['phase'] == '14' and r['type'] == 'NDEATH')]


def t_offline_14(d):
    s = copy.deepcopy(next(r for r in d['uns'] if r['phase'] == '14' and r['topic'] == STATUS) if any(
        r['phase'] == '14' and r['topic'] == STATUS for r in d['uns']) else next(
        r for r in d['uns'] if r['phase'] == '13' and r['topic'] == STATUS))
    s['phase'] = '14'
    s['body']['online'] = False
    d['uns'].append(s)


def t_live_12(d):
    r = next(r for r in d['ret12'] if r['topic'] == BASE + d['node'] + '/Rpm')
    r['body']['state'] = 'LIVE'


def t_stale_14(d):
    r = next(r for r in d['ret14'] if r['topic'] == BASE + d['node'] + '/Secret')
    r['body']['state'] = 'STALE'


def t_bdseq_13(d):
    for r in d['uns']:
        if r['phase'] == '13' and r['topic'] == STATUS:
            r['body']['bdSeq'] -= 1


def t_late_other(d):
    r = next(r for r in d['spb'] if r['phase'] == '14' and r['type'] == 'NDEATH')
    next(m for m in r['payload']['metrics'] if m['name'] == 'bdSeq')['value'] -= 1


TAMPERINGS = [
    ('a LIVE value changed', t_value, ['value and datatype']),
    ('sourceTime changed or made up', t_source_time, ['sourceTime and serverTime']),
    ('serverTime changed or made up', t_server_time, ['sourceTime and serverTime']),
    ('quality changed', t_quality, ['quality and uaStatusCode']),
    ('definitionSha256 of a LIVE value changed', t_generation, ['generation, seq and definitionSha256']),
    ('a _status bdSeq changed', t_bdseq, ['every _status bdSeq']),
    ('a field outside the contract added', t_extra, ['value messages carry only']),
    ('no sample in phase 1', t_no_first_data, ['1 first start']),
    ('a LIVE value of the earlier session after the NDEATH', t_old_live, ['13 every member stays STALE']),
    ('the late NDEATH missing from the broker record', t_no_late, ['14 the late NDEATH']),
    ('status online false after the late NDEATH', t_offline_14, ['14 after the late NDEATH']),
    ('a member LIVE for a new subscriber before the new birth', t_live_12, ['12 no member LIVE']),
    ('a member STALE for a new subscriber after the late NDEATH', t_stale_14, ['14 a new subscriber']),
    ('status bdSeq of the session before after the new birth', t_bdseq_13, ['13 new NBIRTH']),
    ('the late NDEATH with the bdSeq of another session', t_late_other, ['14 the late NDEATH']),
]


def selftest(data, device):
    def failed(d, dev):
        return [n for n, ok in judge(d['uns'], d['spb'], dev, d['ret12'], d['ret14'], d['errors']) if not ok]

    base = failed(data, device)
    if base:
        print('selftest: the record itself fails: ' + '; '.join(base))
        return 1
    missed = []
    for label, tamper, expected in TAMPERINGS:
        d = copy.deepcopy(data)
        try:
            tamper(d)
        except StopIteration:
            print('MISSED ' + label + ' (nothing to tamper with)')
            missed.append(label)
            continue
        names = failed(d, device)
        ok = any(n.startswith(e) for n in names for e in expected)
        print(('caught ' if ok else 'MISSED ') + label + (f' ({len(names)} failed)' if ok else ''))
        if not ok:
            missed.append(label)
    other = None if device else 'synthetic-site:record-line-a'
    names = failed(data, other)
    print(('caught ' if names else 'MISSED ') + 'the record judged as the other path'
          + (f' ({len(names)} failed)' if names else ''))
    if not names:
        missed.append('other path')
    print(f'selftest: {len(TAMPERINGS) + 1 - len(missed)} of {len(TAMPERINGS) + 1} tamperings caught')
    return 1 if missed else 0


def main(argv):
    if len(argv) == 2 and argv[0] == '--ndeath':
        sys.stdout.buffer.write(ndeath(int(argv[1])))
        return 0
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument('uns')
    ap.add_argument('spb')
    ap.add_argument('--device')
    ap.add_argument('--retained-12', dest='retained12', required=True)
    ap.add_argument('--retained-14', dest='retained14', required=True)
    ap.add_argument('--selftest', action='store_true')
    a = ap.parse_args(argv)
    spb, errors = load_spb(a.spb)
    data = {'uns': checker.load(a.uns), 'spb': spb, 'errors': errors, 'node': a.device or '_node',
            'ret12': checker.load(a.retained12), 'ret14': checker.load(a.retained14)}
    if a.selftest:
        return selftest(data, a.device)
    report = []
    results = judge(data['uns'], spb, a.device, data['ret12'], data['ret14'], errors, report)
    for name, ok in results:
        print(('PASS ' if ok else 'FAIL ') + name)
    for line in report:
        print(line)
    failed = sum(1 for _, ok in results if not ok)
    print(f'{failed} failed of {len(results)} checks')
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
