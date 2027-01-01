"""I07-B2. Point-in-time joins over existing evidence, never additional load rows."""
from collections import defaultdict

import temporal_dataset_core as core
from temporal_ap_v3 import _id


def _dominant(counts):
    largest = max(counts.values(), default=0)
    winners = [k for k, v in counts.items() if largest and v == largest]
    return winners[0] if len(winners) == 1 else None


def _endpoint(node, radio, mac, side, link, records, index):
    """Join the exact native bin. Keep minute evidence at its original scope."""
    result = dict(ap_id=node['ap_id'], radio=radio, peer_mac=mac, side=side,
                  status_record_id=node['source_record_id'], quality='no_report',
                  bytes=None, packets=None, dominant_tid=None, dominant_ac=None)
    if not node.get('traffic_report_available') or not radio:
        return result
    rid = node['inventory_record_id']
    data = records[rid]['data']
    result['report_record_id'] = rid
    matches = [(j, p) for j, p in enumerate(data['peers'])
               if p.get('peer_type') == 'backhaul_ap' and p.get('peer_mac') == mac
               and p.get('radio') == radio and p.get('freq_mhz') == link['freq_mhz']]
    if len(matches) != 1:
        result['quality'] = 'ambiguous_peer' if matches else 'missing_peer'
        return result
    j, peer = matches[0]
    result['peer_index'] = j
    if side == 'rx' and 'rx_chain_rssi' in peer:
        result['minute_rssi'] = dict(scope='peer_rx', path=f'peers/{j}/rx_chain_rssi',
                                     quality=peer['rx_chain_rssi']['quality'])
    key = (node['clip_id'], rid, radio)
    identity = (mac, peer.get('interface'), peer.get('link_id'))
    minute = index[key, identity if side == 'rx' else None, 'ap_'+side, None]
    result['minute_ppdu'] = dict(scope='peer_rx' if side == 'rx' else 'radio_tx',
                                 population_match=False,
                                 observation_ids={k: v['observation_id'] for k, v in minute.items()})
    rows = index[key, identity, 'ap_'+side, node['source_offset_sec']]
    if set(rows) != {'bytes', 'packets'}:
        result['quality'] = 'missing_window'
        return result
    window = rows['bytes']['measurement_window']
    i = window['window']
    result.update(window=i, observation_ids={k: v['observation_id'] for k, v in rows.items()})
    audit = next((w for w in peer.get('wireless_windows', ()) if w['window'] == i), None)
    entry = next((w for w in peer.get('increments_10s', ()) if w['window'] == i), None)
    if not audit or not entry:
        result['quality'] = 'missing_window'
        return result
    result.update(by_tid=entry.get('tid_'+side), packet_audit=audit[side])
    for row in rows.values():
        quality = row['measurement']['quality']
        if quality != 'valid' or row['truncated_start'] or row['truncated_end']:
            result['quality'] = quality if quality != 'valid' else 'clipped'
            return result
    if peer.get('departed') or peer.get('counter_reset') or not audit['stable']:
        result['quality'] = 'unstable_peer'
        return result
    result.update(quality='valid', bytes=rows['bytes']['measurement']['value'],
                  packets=rows['packets']['measurement']['value'])
    if audit[side]['quality'] in ('exact', 'residual'):
        # Exclude the driver's no-TID bucket and non-WMM TIDs.
        result.update(dominant_tid=_dominant({int(k): v for k, v in result['by_tid'].items()
                                              if int(k) < 8}),
                      dominant_ac=_dominant(audit[side]['by_ac']))
    return result


def _different(tx, rx, field):
    if tx[field] is None or rx[field] is None:
        return None
    return tx[field] != rx[field]


def normalize(source, records, out):
    """One DL and UL view per resolved child boundary. No carry across boundaries."""
    uid = source.session_uid
    nodes = {(t['clip_id'], t['source_offset_sec'], t['ap_id']): t
             for t in out['topology'] if t['session_uid'] == uid}
    index = defaultdict(dict)
    for stream in ('observations', 'radio_observations'):
        for row in out[stream]:
            if row['session_uid'] != uid:
                continue
            kind = row['counting_point']
            if kind == 'radio_firmware':
                identity = None
            elif kind in ('wireless', 'htt_peer') and row.get('peer_type') == 'backhaul_ap':
                identity = (row['peer_mac'], row.get('interface'), row.get('link_id'))
            else:
                continue
            key = (row['clip_id'], row['source_record_id'], row['radio'])
            at = row['source_start_sec'] if kind == 'wireless' else None
            group = index[key, identity, row['direction'], at]
            core.require(row['metric'] not in group, 'Duplicate backhaul observation')
            group[row['metric']] = row

    count = 0
    for (clip, at, _), child in nodes.items():
        link = child['upstream']
        if link['kind'] != 'wireless_backhaul':
            continue
        parent = nodes[clip, at, link['parent_ap']]
        endpoints = ((parent, link['parent_radio'], link['child_sta_mac']),
                     (child, link['child_radio'], link['parent_bssid']))
        directions = child['backhaul_directions'] = {}
        for direction, (sender, receiver) in [('DL', endpoints), ('UL', endpoints[::-1])]:
            tx = _endpoint(*sender, 'tx', link, records, index)
            rx = _endpoint(*receiver, 'rx', link, records, index)
            directions[direction] = dict(
                hop_window_id=_id(uid, child['topology_id'], direction),
                tx=tx, rx=rx, accounting='same_hop_never_sum_endpoints',
                contention_evidence='tx', dominant_tid_mismatch=_different(tx, rx, 'dominant_tid'),
                dominant_ac_mismatch=_different(tx, rx, 'dominant_ac'))
            count += 1
    return count
