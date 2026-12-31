"""I02-B. Point-in-time topology for a single archived v3 controller.

A frame boundary is the NMS view time. last_seen is separate. Never synthesize
an attachment from bytes, a planned command or a previous frame.
"""
from collections import defaultdict
from datetime import timedelta

import temporal_dataset_core as core
from temporal_ap_v3 import _id, _identities


def _match(items, reason):
    if len(items) != 1:
        raise ValueError(reason)
    return items[0]


def _interfaces(status, report):
    """Interface numbering is independent of ath12k physical radio numbering."""
    radios = report['radios']
    result = []
    seen = set()
    for item in status.get('interfaces') or []:
        if item.get('enabled') is False:
            continue
        bssid = (item.get('bssid') or '').lower()
        if not bssid or bssid in seen:
            raise ValueError('Missing or duplicate BSSID')
        seen.add(bssid)
        band = (item.get('band') or '').lower()
        keys = ('channel', 'freq_mhz', 'channel_width_mhz')
        if not band or not all(core.number(item.get(k)) and item[k] > 0 for k in keys):
            raise ValueError('Incomplete interface channel configuration')
        radio = _match([r for r in radios if (r.get('band') or '').lower() == band
                        and all(r.get(k) == item[k] for k in keys)
                        and item.get('radio', r['radio']) == r['radio']],
                       'Missing or ambiguous physical radio')
        result.append(dict(item, radio=radio['radio'], bssid=bssid, enabled=True,
                           antenna_count=status.get('antenna_count')))
    if not result:
        raise ValueError('No active interfaces')
    return result


def _associations(status, interfaces, identities):
    links = []
    seen = set()
    if not isinstance(status.get('associations'), list):
        raise ValueError('Missing association list')
    for peer in status['associations']:
        if peer.get('associated') is False:
            continue
        mac = (peer.get('sta_mac') or peer.get('peer_mac') or '').lower()
        if not mac or mac in seen:
            raise ValueError('Missing or duplicate associated MAC')
        seen.add(mac)
        fields = [k for k in ('bssid', 'ifname', 'band', 'ssid') if peer.get(k)]
        if not fields:
            raise ValueError('Missing association binding')
        choices = [v for v in interfaces if all(
            (v.get(k) == peer[k] if k in ('ssid', 'ifname') else
             (v.get(k) or '').lower() == peer[k].lower()) for k in fields)]
        iface = _match(choices, 'Missing or ambiguous association binding')
        device, role = identities.get(mac, (None, 'unknown'))
        links.append(dict(device_id=device, interface_role=role, associated=True,
                          serving_ap=status['ap_id'], peer_mac=mac, bssid=iface['bssid'],
                          radio=iface['radio'], interface=iface.get('ifname')))
    return links


def _snapshot(status, report, identities):
    ap = status['ap_id']
    source = report['reporting_ap'] or {}
    if (source.get('role') != 'controller' or status.get('backhaul_mac') != ''
            or status.get('online') is False):
        raise ValueError('Expected a single active controller without a wireless parent')
    if not source.get('mac') or source['mac'].lower() != (status.get('mac') or '').lower():
        raise ValueError('Status and report MAC mismatch')
    if not status.get('last_seen'):
        raise ValueError('Missing AP last_seen')
    interfaces = _interfaces(status, report)
    return dict(ap_id=ap, interfaces=interfaces,
                associations=_associations(status, interfaces, identities),
                upstream=dict(kind='wired_gateway', basis='controller_without_wireless_parent'),
                last_seen=status['last_seen'])


def _binding(view):
    return frozenset((v['bssid'], v['radio'], v['band'].lower(), v['channel'],
                      v['freq_mhz'], v['channel_width_mhz'], v.get('ifname'))
                     for v in view['interfaces'])


def normalize(source, clips, records, out):
    """Reuse only verified radio bindings for one adjacent minute. Keep stale APs in archive_ap_status."""
    inventories = defaultdict(list)
    reporting_aps = defaultdict(set)
    frames = defaultdict(list)
    for rid, record in records.items():
        if record['session_uid'] != source.session_uid:
            continue
        body = record['data']
        if record['kind'] == 'ap':
            first = body['windows_10s'][0]
            start = core.parse_time(first['nominal_start_utc']) - timedelta(seconds=10*first['window'])
            inventories[body['ap_id'], start].append((rid, body))
            reporting_aps[start].add(body['ap_id'])
        elif record['kind'] == 'archive_ap_status' and body.get('state') == 'active':
            for prov in record['provenance']:
                clock = prov.get('forward_timing') or {}
                stamp = core.epoch_iso(clock.get('boundary_epoch'))
                if stamp and clock.get('kind') == 'status' and clock.get('period_sec') == 10:
                    at = core.parse_time(stamp)
                    if at.second % 10 == 0 and not at.microsecond:
                        frames[at].append((rid, prov))

    identities = _identities(source.identity)
    total = repeated = 0
    for clip in clips:
        cid = clip['clip_id']
        previous = {}
        verified = None
        count = 0
        for at, occurrences in sorted(frames.items()):
            offset = (at-source.origin).total_seconds()
            if not clip['source_start_sec'] <= offset < clip['source_end_sec']:
                continue
            point = dict(clip_id=cid, source_offset_sec=offset,
                         dataset_offset_sec=offset-clip['source_start_sec']+clip['dataset_start_sec'])
            # Equal retries share the same raw status ID. Never pick a winner
            # between conflicting snapshots or collapse a mesh into one AP.
            ids = {rid for rid, _ in occurrences}
            if len(ids) != 1:
                verified = None
                out['quality'].append(dict(point, kind='ap_topology_conflict',
                                           archive_record_ids=sorted(ids)))
                continue
            raw_id, prov = occurrences[0]
            status = records[raw_id]['data']
            ap = status.get('ap_id')
            minute = at.replace(second=0)
            reuse = {}
            try:
                if len(reporting_aps[minute]) > 1:
                    raise ValueError('Multiple reporting APs require mesh topology support')
                if reporting_aps[minute]:
                    inventory_id, report = _match(inventories[ap, minute],
                                                  'Missing or conflicting AP v3 radio inventory')
                    view = _snapshot(status, report, identities)
                    verified = (minute, ap, inventory_id, _binding(view), raw_id)
                else:
                    # Only a real same-minute join can seed reuse. Never chain
                    # inferred bindings, copy a peer list or create traffic.
                    if not verified or verified[:2] != (minute-timedelta(minutes=1), ap):
                        raise ValueError('No matching AP v3 radio inventory for this minute')
                    start, _, inventory_id, binding, seed = verified
                    view = _snapshot(status, records[inventory_id]['data'], identities)
                    if _binding(view) != binding:
                        raise ValueError('Radio binding changed since verified inventory')
                    seen = core.archive_time(view['last_seen'])
                    generated = core.epoch_iso(prov['forward_timing'].get('generated_epoch'))
                    upper = core.parse_time(generated) if generated else at
                    if seen < at-timedelta(seconds=10) or seen > min(upper, at+timedelta(seconds=10)):
                        raise ValueError('AP status outside current reporting cycle')
                    reuse = dict(inventory_source='prior_verified', inventory_minute_utc=start.isoformat(),
                                 inventory_age_sec=int((at-start).total_seconds()),
                                 inventory_verified_status_id=seed, traffic_report_available=False)
            except (ValueError, TypeError) as exc:
                verified = None
                out['quality'].append(dict(point, kind='ap_topology_unresolved',
                                           source_record_id=raw_id, detail=str(exc)))
                continue
            report_id = _id(source.session_uid, ap, at.isoformat(), raw_id)
            rid = 'status_' + report_id
            same = previous.get(ap) == view['last_seen']
            previous[ap] = view['last_seen']
            data = dict(view, observed_at=at.isoformat(), report_id=report_id, synthetic=False,
                        clock_basis='nms_status_boundary', repeated_last_seen=same,
                        archive_record_id=raw_id, inventory_record_id=inventory_id,
                        web_received_epoch=prov['forward_timing'].get('web_received_epoch'))
            if reuse:
                data.update(reuse)
                out['quality'].append(dict(point, kind='ap_topology_inventory_reused',
                                           source_record_id=rid, archive_record_id=raw_id,
                                           inventory_record_id=inventory_id, **reuse))
            records[rid] = dict(record_id=rid, kind='status', session_id=source.session_id,
                                session_uid=source.session_uid, data=data, synthetic=False,
                                provenance=[p for _, p in occurrences])
            out['topology'].append(dict(data, **point, topology_id=_id(cid, report_id),
                                        session_id=source.session_id, session_uid=source.session_uid,
                                        source_record_id=rid, boundary_context=False,
                                        interpretation='snapshot_only_no_assumed_hold'))
            if same:
                repeated += 1
                out['quality'].append(dict(point, source_record_id=rid, kind='ap_repeated_last_seen'))
            if any(a['interface_role'] == 'unknown' for a in view['associations']):
                out['quality'].append(dict(point, source_record_id=rid, kind='ap_unknown_station'))
            count += 1
        total += count
        if not count:
            out['quality'].append(dict(clip_id=cid, kind='ap_topology_unavailable'))
        elif count*10 < clip['duration_sec']:
            out['quality'].append(dict(clip_id=cid, kind='ap_topology_incomplete', observed=count))
    return dict(ap_topology_normalization='single_v3_controller' if total else 'unavailable',
                topology_snapshots=total, repeated_last_seen=repeated)
