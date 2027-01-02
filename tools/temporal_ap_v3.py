"""I02-A. Project real AP v3 counters into temporal v2, without inferring topology."""
import temporal_peer_windows

from collections import defaultdict
from datetime import timedelta
from hashlib import sha256
from math import fsum, log10

import temporal_dataset_core as core


def _id(*parts):
    return sha256(core.canonical(parts).encode()).hexdigest()


def _identities(snapshot):
    identities = defaultdict(set)
    for device, info in (snapshot.get('device_identity') or {}).get('robots', {}).items():
        for role, iface in info.get('interfaces', {}).items():
            if role in ('payload', 'control') and iface.get('mac'):
                identities[iface['mac'].lower()].add((device, role))
    return {mac: next(iter(values)) for mac, values in identities.items() if len(values) == 1}


def _grid(raw):
    """Use nominal UTC for joins. Never round a late read onto a different window."""
    origin = None
    grid = {}
    for item in raw['windows_10s']:
        i = item['window']
        core.require(type(i) is int and 0 <= i < 6 and i not in grid, 'Invalid AP v3 window index')
        start = core.parse_time(item['nominal_start_utc'])
        end = core.parse_time(item['nominal_end_utc'])
        base = start - timedelta(seconds=10*i)
        core.require(end-start == timedelta(seconds=10) and not base.second and not base.microsecond
                     and (not grid or base == origin), 'Inconsistent AP v3 minute')
        origin = base
        grid[i] = item
    core.require(grid, 'Missing AP v3 grid')
    return origin, grid


def _indexed(rows):
    result = {}
    for item in rows or ():
        i = item['window']
        core.require(type(i) is int and 0 <= i < 6 and i not in result, 'Duplicate or invalid AP v3 bin')
        result[i] = item
    return result


def _quality(group, entry):
    if group.get('counter_reset') is True or entry.get('status') == 'reset':
        return 'reset'
    if group.get('valid') is not True or group.get('counter_reset') is not False:
        return 'unavailable'
    if entry.get('status') != 'ok':
        return 'missing'
    duration = entry.get('duration_s')
    if entry.get('spans') != 1 or not core.number(duration) or duration <= 0:
        return 'partial'
    return 'valid'


def _counter(x):
    return core.number(x) and x >= 0


def _htt_fallback(group, entry, metric, window):
    """Only the observed missing-survey case. Preserve the failed group verbatim."""
    if (entry.get('source') != 'htt_cca_last_records' or group.get('valid') is not False
            or group.get('reason') != 'read_failed' or group.get('counter_reset') is not False
            or entry.get('status') != 'ok' or type(entry.get('spans')) is not int
            or entry['spans'] != 1
            or not _counter(entry.get('duration_s')) or entry['duration_s'] <= 0):
        return None
    active, busy = entry.get('active_ms'), entry.get('busy_ms')
    value = entry.get(metric)
    if not (_counter(active) and _counter(busy) and 0 < active and busy <= active
            and _counter(value) and value <= active):
        return None
    # HTT duration can track active_ms even on a short startup read.
    # Compare against the independent AP clock as well as the reported span.
    try:
        lo = core.parse_time(window['actual_start_utc'])
        hi = core.parse_time(window['actual_end_utc'])
        start = core.parse_time(window['start'])
        end = core.parse_time(window['end'])
    except (ValueError, TypeError, OverflowError):
        return None
    if hi <= lo:
        return None
    elapsed_ms = (hi - lo).total_seconds() * 1000
    reported_ms = entry['duration_s'] * 1000
    result = dict(value=value, source=entry['source'], quality='unverified',
                  reason='window_ok_group_read_failed')
    # Keep rx_ms and tx_ms diagnostic only. Qualify active/busy together.
    if metric in ('active_ms', 'busy_ms'):
        if (abs((lo - start).total_seconds()) > 0.5 or abs((hi - end).total_seconds()) > 0.5
                or not 9500 <= elapsed_ms <= 10500
                or any(abs(active - duration) > duration * 0.05
                       for duration in (elapsed_ms, reported_ms))):
            result.update(quality='unavailable', reason='htt_window_duration_mismatch')
        else:
            result.update(quality='estimated', qualification='htt_active_busy_v1',
                          elapsed_ms=elapsed_ms, active_tolerance_pct=5)
    return result


def _shares(peer, side):
    """Audit minute TID coverage without allocating bytes or modifying measured counts."""
    tid = peer.get('tid_packets') or {}
    stats = tid.get(side) or {}
    diff = stats.get('difference_to_total')
    by_tid = stats.get('by_tid')
    ac = stats.get('by_ac') or {}
    result = dict(method='h12_packet_share', difference_to_total=diff,
                  tid_total=None, eligible=False, reason='missing_or_invalid_tid')
    if (tid.get('valid') is not True or peer.get('counter_reset') is not False
            or not isinstance(by_tid, dict) or type(diff) is not int
            or set(ac) != {'VO','VI','BE','BK'}
            or any(type(n) is not int or n < 0 for n in (*by_tid.values(), *ac.values()))):
        return result
    total = sum(by_tid.values())
    result['tid_total'] = total
    if diff or total != sum(ac.values()) or by_tid.get('16', 0):
        result['reason'] = 'unreconciled_tid'
    else:
        result.update(eligible=True, reason=None)
    return result


# E01/I04-A. Segment labels are unconfirmed. Never treat columns as antennas
# or combine the base and extended matrices. The firmware reports tenths of dB.
HTT_COLUMN = 0


def _cell(matrix, index):
    if not isinstance(matrix, list) or index >= len(matrix):
        return None
    row = matrix[index]
    return row[HTT_COLUMN] if isinstance(row, list) and len(row) > HTT_COLUMN else None


def _rssi(value):
    return core.number(value) and -128 < value < 0


def _rx_chains(htt, grid):
    """Verify the AP's minute means at their original precision. Keep raw HTT intact."""
    field = 'rx_per_chain_rssi_in_dbm'
    means = htt.get(field + '_mean')
    counts = htt.get(field + '_valid_samples')
    fresh = []
    seen = set()
    duplicate = False
    for sample in htt.get('readings') or ():
        if not isinstance(sample, dict) or sample.get('read_ok') is not True or sample.get('fresh') is not True:
            continue
        window = sample.get('window')
        if type(window) is not int or window not in grid:
            continue
        if window in seen:
            duplicate = True
        seen.add(window)
        fresh.append(sample)

    # The AP has four RX chains. Driver matrices may contain additional padding.
    chains = []
    for i in range(4):
        mean, count = _cell(means, i), _cell(counts, i)
        readings = [_cell(sample.get(field), i) for sample in fresh]
        valid = [x for x in readings if _rssi(x)]
        reason = None
        if duplicate:
            reason = 'duplicate_fresh_window'
        elif not valid:
            reason = 'no_fresh_samples'
        elif type(count) is not int or count != len(valid):
            reason = 'sample_count_mismatch'
        elif not _rssi(mean):
            reason = 'invalid_mean'
        else:
            check = 10 * log10(fsum(10 ** (x / 10) for x in valid) / count)
            if abs(mean - check) > 0.05 + 1e-9:
                reason = 'linear_mean_mismatch'
        chains.append(dict(chain_index=i, mean_dbm=mean if reason is None else None,
                           valid_samples=count if reason is None else 0, reason=reason))
    n = sum(c['valid_samples'] > 0 for c in chains)
    return dict(chains=chains, source='htt.' + field + '_mean', column=HTT_COLUMN,
                segment_policy='provisional_column_0', aggregation='fresh_linear_power_mean',
                quality='complete' if n == 4 else 'partial' if n else 'unavailable',
                fresh_readings=[dict(window=x['window'], time_utc=x.get('time_utc'),
                                     frame_type=x.get('per_chain_rssi_pkt_type')) for x in fresh])


# I04-A1. This tolerance labels a boundary, not an assumed reporting delay.
HTT_BOUNDARY_TOLERANCE_S = 1.0


def _boundary(sample, slot):
    try:
        at = core.parse_time(sample.get('time_utc'))
        for name in ('start', 'end'):
            dt = (at - core.parse_time(slot['nominal_' + name + '_utc'])).total_seconds()
            if abs(dt) <= HTT_BOUNDARY_TOLERANCE_S:
                return name, dt
    except (ValueError, TypeError, KeyError, OverflowError):
        pass
    return 'unknown', None


def _payload_rssi(peer, grid):
    """Keep firmware evidence intact. U11 consumes chains without checking quality."""
    htt = peer.get('htt') or {}
    result = _rx_chains(htt, grid)
    windows = {w['window']: w for w in peer.get('wireless_windows', ())}
    increments = {w['window']: w for w in peer.get('increments_10s') or ()}
    boundaries = set()
    timings = []
    for sample in htt.get('readings') or ():
        if not isinstance(sample, dict) or sample.get('read_ok') is not True:
            continue
        i = sample.get('window')
        if type(i) is not int or i not in grid:
            boundaries.add('unknown')
            continue
        boundary, offset = _boundary(sample, grid[i])
        boundaries.add(boundary)
        w = windows.get(i, {})
        n = sample.get('rx_packets_since_previous')
        reported = increments.get(i, {}).get('rx_packets')
        match = None
        if boundary == 'end' and type(n) is int and type(reported) is int:
            match = n == reported and n >= 0
        timings.append(dict(window=i, time_utc=sample.get('time_utc'), boundary=boundary,
                            offset_s=offset, rx_packets_match=match,
                            aligned=boundary == 'end' and match is True and n > 0
                            and sample.get('fresh') is True and w.get('stable') is True))
    convention = next(iter(boundaries)) if len(boundaries) == 1 else (
        'mixed' if boundaries else 'unknown')
    if convention != 'end':
        for item in timings:
            item['aligned'] = False

    # I04-A2. A reset alone cannot prove a reconnect. Either disqualifies
    # a pooled minute. C2 retains event times and raw per-reading matrices.
    events = [idx for w in windows.values() for idx in w.get('event_indices', [])]
    reset = (peer.get('counter_reset') is True or
             (htt.get('counters') or {}).get('counter_reset') is True or
             any(w.get('transitional') for w in windows.values()))
    if events:
        association = 'transition'
    elif reset:
        association = 'reset'
    elif 'wireless_windows' not in peer:
        association = 'legacy_unverified'
    elif peer.get('association_events_valid') is not True:
        association = 'unknown'
    else:
        association = 'stable'
    result.update(timing_convention=convention, reading_timing=timings,
                  association_scope=association, event_indices=events)
    if association in ('transition', 'reset', 'unknown'):
        result.update(quality='unavailable', reason='association_' + association, chains=[])
    return result


class _Minute:
    def __init__(self, source, out, clips, record, raw, origin, grid):
        self.out, self.source, self.record = out, source, record
        self.clips, self.origin, self.grid = clips, origin, grid
        self.data = record['data']
        self.raw = raw
        self.complete = self.raw.get('complete') is True and len(grid) == 6
        self.groups = self.raw.get('counter_groups') or {}

    def emit(self, identity, path, metric, value, unit, population, group,
             entry=None, pair=None, quality=None, shares=None):
        minute = entry is None
        if minute:
            entry = dict(status='ok' if self.complete else 'partial', spans=1,
                         duration_s=group.get('interval_s'))
        i = None if minute else entry['window']
        native = self.raw if minute else self.grid[i]
        seconds = 60 if minute else 10
        start = self.origin + timedelta(seconds=10*(i or 0))
        end = start + timedelta(seconds=seconds)
        a = (start-self.source.origin).total_seconds()
        b = a + seconds
        window = dict(start=start.isoformat(), end=end.isoformat(), elapsed_sec=seconds,
                      start_offset_sec=a, end_offset_sec=b, clock_basis='nominal_utc',
                      actual_start_utc=native.get('time_start_utc' if minute else 'start_utc'),
                      actual_end_utc=native.get('time_end_utc' if minute else 'end_utc'),
                      actual_duration_s=entry.get('duration_s'), spans=entry.get('spans'),
                      status=entry.get('status'), window=i)
        q = _quality(group, entry)
        if q == 'valid':
            # A startup suffix can be shorter than its nominal 10-second bin.
            lo, hi = window['actual_start_utc'], window['actual_end_utc']
            if not lo or not hi:
                q = 'missing'
            elif core.parse_time(hi) <= core.parse_time(lo):
                q = 'invalid'
            elif not minute and not self.complete and i == min(self.grid) and (
                    len(self.grid) < 6 or self.raw.get('time_start_utc') == lo):
                q = 'partial'
        if q == 'valid':
            q = quality or ('valid' if _counter(value) else 'unavailable')
        measurement = dict(value=value if q == 'valid' else None, quality=q, unit=unit,
                           population=population, origin='measured',
                           counter_reset=q == 'reset', counter_group=group,
                           source=entry.get('source'))
        if (identity['counting_point'] == 'channel_time' and not minute
                and (self.raw.get('reporting_ap') or {}).get('role') == 'agent'):
            candidate = _htt_fallback(group, entry, metric, window)
            if candidate:
                if not self.complete and i == min(self.grid):
                    candidate['quality'] = 'partial'
                measurement['htt_fallback'] = candidate
        rid = self.record['record_id']
        report = self.data['report_id']
        stream = 'observations' if 'peer_mac' in identity else 'radio_observations'
        series = _id(self.source.session_uid, self.data['ap_id'], identity, metric)
        for clip in self.clips:
            mapping = core.interval_mapping(a, b, clip)
            if not mapping:
                continue
            cid = clip['clip_id']
            oid = _id(cid, series, a, b)
            clipped = mapping['truncated_start'] or mapping['truncated_end']
            row = dict(identity, **mapping, observation_id=oid, series_id=series,
                       session_id=self.source.session_id, session_uid=self.source.session_uid,
                       clip_id=cid, ap_id=self.data['ap_id'], source_record_id=rid,
                       report_id=report, synthetic=False, source_path=path,
                       source_kind=identity['counting_point'], metric=metric, measurement=measurement,
                       measurement_window=window, elapsed_sec=seconds,
                       representation='native_minute' if minute else 'native_bin',
                       accounting_group_id=_id(series, report),
                       aggregation_rule='choose_native_bins_or_minute_total_never_both',
                       usable_for_learning=q == 'valid' and not clipped)
            if clipped and measurement.get('htt_fallback'):
                row['measurement'] = dict(measurement, htt_fallback=dict(
                    measurement['htt_fallback'], quality='clipped'))
            if pair:
                row.update(pair_id=_id(report, pair), population_match=False)
                # Nominate a candidate only. RunPDT checks the other half and
                # applies the selected header time. A candidate is never a match.
                if q == 'valid' and not clipped and value > 0 and (
                        identity.get('interface_role') == 'payload' or stream == 'radio_observations'):
                    row['h12_candidate'] = ('radio_tx' if stream == 'radio_observations'
                                            else 'peer_rx')
            if shares is not None and identity['interface_role'] == 'payload':
                row['h12_packet_audit'] = shares
            self.out[stream].append(row)
            if q != 'valid' or clipped:
                self.out['quality'].append(dict(clip_id=cid, source_record_id=rid,
                    observation_id=oid, kind=q if q != 'valid' else 'clipped_window'))

    def bins(self, entries):
        entries = _indexed(entries)
        for i in sorted(self.grid):
            yield entries.get(i, dict(window=i, status='missing'))

    def gateway(self, identities):
        gateway = self.raw.get('gateway_stations')
        if gateway is None:
            return None
        result = []
        for item in self.bins(gateway.get('windows')):
            q = _quality(self.groups.get('gateway') or {}, item)
            stations = []
            for mac, counters in (item.get('stations') or {}).items():
                device, role = identities.get(mac.lower(), (None, 'unknown'))
                station = dict(peer_mac=mac.lower(), device_id=device, interface_role=role)
                for field in ('download_bytes', 'upload_bytes'):
                    values = (counters or {}).get(field) or {}
                    station[field] = {ac: values[ac] if q == 'valid' and _counter(values.get(ac))
                                      else None for ac in ('VO', 'VI', 'BE', 'BK')}
                stations.append(station)
            result.append(dict(window=item['window'], quality=q, stations=stations,
                               status=item.get('status'), spans=item.get('spans'),
                               duration_s=item.get('duration_s')))
        return result

    def radio(self, radio, path):
        ident = {k: radio.get(k) for k in ('radio','band','channel','channel_width_mhz','freq_mhz')}
        groups = radio.get('counter_groups') or {}
        survey = dict(ident, direction='channel', counting_point='channel_time')
        for item in self.bins(radio.get('channel_time_10s')):
            active, busy = item.get('active_ms'), item.get('busy_ms')
            invalid = _counter(active) and _counter(busy) and busy > active
            for metric in ('active_ms','busy_ms','rx_ms','tx_ms'):
                self.emit(survey, path+'/channel_time_10s', metric, item.get(metric), 'ms',
                          'radio channel time', groups.get('channel_time') or {}, item,
                          quality='invalid' if invalid and metric in ('active_ms','busy_ms') else None)
        tx = radio.get('tx') or {}
        for metric, unit in [('ppdus_tried_total','PPDU'), ('ppdu_duration_sum_us','us')]:
            self.emit(dict(ident, direction='ap_tx', counting_point='radio_firmware'),
                      path+'/tx/'+metric, metric, (tx.get(metric) or {}).get('value'), unit,
                      'radio TX attempts (candidate pair)', groups.get('pdev_tx') or {},
                      pair=path+'/tx')

    def peer(self, peer, path):
        common = {k: peer.get(k) for k in ('peer_mac','peer_type','radio','interface','link_id',
                                           'freq_mhz','peer_ap','device_id','interface_role')}
        common.update(serving_ap=self.data['ap_id'], classification_coverage='wireless_only')
        group = self.groups.get('peers') or {}
        tid = peer.get('tid_packets') or {}
        for side in ('tx','rx'):
            ident = dict(common, direction='ap_'+side, category='ALL', counting_point='wireless')
            for item in self.bins(peer.get('increments_10s')):
                for metric in ('bytes','packets'):
                    self.emit(ident, path+'/increments_10s/'+side+'_'+metric, metric,
                              item.get(side+'_'+metric), metric, 'wireless '+side+' '+metric, group, item)
            # Packet observations only. Do not turn gateway labels into wireless queues.
            counts = (tid.get(side) or {}).get('by_ac') or {}
            if counts:
                shares = _shares(peer, side)
                for ac in ('VO','VI','BE','BK'):
                    self.emit(dict(ident, category=ac, counting_point='wireless_tid'),
                              path+'/tid_packets/'+side+'/by_ac/'+ac, 'packets', counts.get(ac),
                              'packets', 'wireless MSDU by AC', group, shares=shares,
                              quality=('reset' if peer.get('counter_reset') else
                                       None if tid.get('valid') is True else 'unavailable'))
        counters = (peer.get('htt') or {}).get('counters') or {}
        bw = counters.get('rx_bw') or {}
        # Firmware v3 provides one count per bandwidth, including 320 MHz.
        widths = ('20', '40', '80', '160', '320')
        count = sum(bw[k] for k in widths) if all(_counter(bw.get(k)) for k in widths) else None
        ms = counters.get('peer_rx_active_dur_ms')
        pair = path+'/htt/counters'
        rx = dict(common, direction='ap_rx', category='ALL', counting_point='htt_peer')
        for name, val, unit, field in [('rx_ppdu_count', count, 'PPDU', 'rx_bw'),
                                      ('rx_ppdu_duration', ms*1000 if _counter(ms) else None,
                                       'us', 'peer_rx_active_dur_ms')]:
            self.emit(rx, pair+'/'+field, name, val, unit, 'peer RX (candidate pair)',
                      counters, pair=pair)


def normalize(source, clips, records, out):
    """Index by AP and nominal minute. Retain all raw copies, count equal retries once."""
    identities = _identities(source.identity)
    reports = {}
    for rid, rec in list(records.items()):
        if rec['session_uid'] != source.session_uid or rec['kind'] != 'archive_ap_report':
            continue
        wrapper = rec['data']
        if not isinstance(wrapper, dict) or not isinstance(wrapper.get('raw'), dict):
            continue
        raw = wrapper['raw']
        if raw.get('format_version') != 3:
            continue
        ap = wrapper.get('ap_id') or raw.get('device_name')
        core.require(ap and raw.get('device_name') in (None, ap), 'AP v3 identity mismatch')
        if not raw.get('windows_10s'):
            for clip in clips:
                out['quality'].append(dict(clip_id=clip['clip_id'], source_record_id=rid,
                                           kind='ap_v3_grid_unavailable'))
            continue
        origin, grid = _grid(raw)
        key = (ap, origin)
        if key in reports:
            core.require(reports[key][0] == raw, 'Conflicting AP v3 reports for one minute')
            reports[key][2].append(rid)
        else:
            reports[key] = (raw, grid, [rid])

    used = 0
    for (ap, origin), (raw, grid, refs) in sorted(reports.items()):
        offset = (origin-source.origin).total_seconds()
        if not any(core.interval_mapping(offset, offset+60, c) for c in clips):
            continue
        report = _id(source.session_uid, ap, origin.isoformat())
        rid = 'ap_'+report
        data = dict(report_id=report, ap_id=ap, format_version=3, synthetic=False,
                    archive_record_ids=refs, peers=[], windows_10s=raw['windows_10s'],
                    complete=raw.get('complete'), counter_groups=raw.get('counter_groups'),
                    reporting_ap=raw.get('reporting_ap'),
                    web_received_epochs=[(p.get('forward_timing') or {}).get('web_received_epoch')
                                         for ref in refs for p in records[ref]['provenance']])
        record = dict(record_id=rid, kind='ap', session_id=source.session_id,
                      session_uid=source.session_uid, synthetic=False, data=data)
        records[rid] = record
        minute = _Minute(source, out, clips, record, raw, origin, grid)
        seen = set()
        for i, radio in enumerate(raw.get('radios') or []):
            core.require(radio.get('radio') and radio['radio'] not in seen, 'Duplicate or missing v3 radio')
            seen.add(radio['radio'])
            minute.radio(radio, f'radios/{i}')
        links = set()
        for section in ('peers','departed_peers'):
            for i, peer in enumerate(raw.get(section) or []):
                mac = peer['peer_mac'].lower()
                link = (mac, peer['radio'], peer.get('interface'), peer.get('link_id'))
                core.require(mac and link not in links, 'Duplicate or missing v3 peer link')
                links.add(link)
                device, role = identities.get(mac, (None, 'unknown'))
                item = dict(peer, peer_mac=mac, device_id=device, interface_role=role,
                            serving_ap=ap, departed=section == 'departed_peers')
                # Only a known active payload MAC can feed the U11 fronthaul path.
                item.pop('rx_chain_rssi', None)
                data['peers'].append(item)
                minute.peer(item, f'{section}/{i}')
        # Keep controller classification outside the wireless byte stream. An
        # absent station never means zero traffic. Do not infer a serving AP.
        temporal_peer_windows.normalize_windows(raw, data, grid)
        for item in data['peers']:
            eligible = item['interface_role'] == 'payload' or item.get('peer_type') == 'backhaul_ap'
            if eligible and not item['departed']:
                item['rx_chain_rssi'] = _payload_rssi(item, grid)
        data['gateway_windows'] = minute.gateway(identities)
        data['radios'] = [{k: radio.get(k) for k in
                           ('radio', 'band', 'freq_mhz', 'channel', 'channel_width_mhz', 'counter_groups')}
                          for radio in raw.get('radios') or []]
        used += 1
    return used
