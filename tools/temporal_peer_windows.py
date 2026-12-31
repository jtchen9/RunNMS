"""I03-C2. Add evidence to the AP record without duplicating temporal series.

Wireless packet classifications cover increments only. A disconnection tail
has no TID breakdown. Never allocate bytes here or add period_total.
"""
from collections import defaultdict

import temporal_dataset_core as core


_AC = ('BE', 'BK', 'BK', 'BE', 'VI', 'VI', 'VO', 'VO')
_FIELDS = ('tx_bytes', 'rx_bytes', 'tx_packets', 'rx_packets')


_TIDS = frozenset(str(i) for i in range(17))


def _count(n):
    return type(n) is int and n >= 0


def _tid(entry, side):
    counts = entry.get('tid_' + side)
    total = entry.get(side + '_packets')
    if not isinstance(counts, dict) or not _count(total):
        return {'quality': 'unavailable'}
    if any(k not in _TIDS or not _count(n)
           for k, n in counts.items()):
        return {'quality': 'invalid'}
    ac = dict.fromkeys(_AC, 0)
    for i, name in enumerate(_AC):
        ac[name] += counts.get(str(i), 0)
    classified = sum(ac.values())
    other = sum(counts.get(str(i), 0) for i in range(8, 16))
    diff = total - sum(counts.values())
    return dict(by_ac=ac, classified_packets=classified, tid16=counts.get('16', 0),
                other_tid_packets=other, difference_to_total=diff,
                coverage=classified / total if total and diff >= 0 else None,
                quality='invalid' if diff < 0 else
                        'exact' if classified == total else 'residual')


def _key(row):
    return (row.get('peer_mac') or '').lower(), row.get('interface')


def _totals(rows):
    if not all(isinstance(row, dict) and all(_count(row.get(k)) for k in _FIELDS)
               for row in rows):
        return None
    return {k: sum(row[k] for row in rows) for k in _FIELDS}


def normalize_windows(raw, data, grid):
    """Annotate each peer once. Event indices refer to the original AP list."""
    peers = data['peers']
    groups = raw.get('counter_groups') or {}
    if ('association_events' not in raw and 'association_events' not in groups
            and not any('tid_tx' in e or 'tid_rx' in e for p in peers
                        for e in p.get('increments_10s') or [])):
        return  # Original v3 retains its minute-only contract.
    events = raw.get('association_events')
    valid = (isinstance(events, list) and
             (groups.get('association_events') or {}).get('valid') is True)
    data['association_events'] = events if isinstance(events, list) else []
    links = defaultdict(list)
    for n, peer in enumerate(peers):
        links[_key(peer)].append(n)
    index = defaultdict(list)
    unresolved = []
    seen = set()
    for n, event in enumerate(data['association_events']):
        if not isinstance(event, dict):
            unresolved.append(n)
            valid = False
            continue
        mac, interface = _key(event)
        matches = links[mac, interface]
        w = event.get('window')
        kind = event.get('event')
        stamp = event.get('time_utc')
        identity = (mac, interface, kind, stamp)
        if (not mac or not interface or len(matches) != 1 or type(w) is not int
                or w not in grid or kind not in ('associated', 'disassociated')
                or not isinstance(stamp, str) or not stamp or identity in seen):
            unresolved.append(n)
            if not matches:
                # An event without a usable interface must not leave the
                # corresponding peer marked stable.
                matches = [i for i, p in enumerate(peers) if _key(p)[0] == mac]
                if not mac:
                    valid = False
            for i in matches:
                index[i, None].append(n)
            continue
        seen.add(identity)
        index[matches[0], w].append(n)
    data['unresolved_event_indices'] = unresolved
    group = groups.get('peers') or {}
    for n, peer in enumerate(peers):
        by_window = {e['window']: e for e in peer.get('increments_10s') or []}
        rows = []
        event_ok = valid and not index[n, None]
        for w in sorted(grid):
            entry = by_window.get(w, {})
            ids = index[n, w]
            tails = [events[j].get('since_last_reading') for j in ids
                     if events[j]['event'] == 'disassociated']
            tail = _totals(tails) if event_ok else None
            status = entry.get('status', 'missing')
            normal = (status == 'ok' and entry.get('spans') == 1
                      and group.get('valid') is True and group.get('counter_reset') is False)
            # A new association can supply counters from zero even in a reset bin.
            rejoined = any(events[j]['event'] == 'associated' for j in ids)
            restart = (status == 'reset' and rejoined and entry.get('spans') == 1
                       and group.get('valid') is True and group.get('counter_reset') is False)
            # Retain a disconnect-only tail even when the wireless bin is
            # missing. No complete total can be inferred in that case.
            accounted = _totals([entry, tail]) if normal or restart else None
            rows.append(dict(window=w, status=status, event_indices=ids,
                             transitional=bool(ids) or status in ('reset', 'disconnected'),
                             stable=normal and event_ok and not ids,
                             tx=_tid(entry, 'tx'), rx=_tid(entry, 'rx'),
                             tail=tail, accounted=accounted))
        peer['wireless_windows'] = rows
        peer['association_events_valid'] = event_ok
        peer['accounted_minute'] = (_totals([r['accounted'] for r in rows])
                                    if len(rows) == 6 and data.get('complete') is True else None)
