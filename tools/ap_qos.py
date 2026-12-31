"""I05-B. Registration-scoped QoS observations, independent of traffic polling."""
import json
import re
from datetime import datetime, timedelta

SCOPE = ('lab_id', 'experiment_id', 'session_id', 'registration_uid')
BANDS = ('2.4G', '5G', '6G')
ACS = ('VO', 'VI', 'BE', 'BK')
TTL = 48 * 3600


def key(config, uid):
    return config.KEY_PREFIX + 'qos:acks:' + uid


def capture(config, scanner, ack, finished_at, received_at):
    """Before XDEL. Retried ACKs have one durable queue entry per AP/command."""
    if not re.fullmatch(r'[0-9]+-[0-9]+', ack.cmd_id):
        return
    r = config.r
    rows = r.xrange(config.key_cmd_stream(scanner), min=ack.cmd_id, max=ack.cmd_id, count=1)
    if not rows:
        return
    cmd = rows[0][1]
    if cmd.get('action') != 'ap.qos.get' or cmd.get('category') != 'ap':
        return
    if not all(cmd.get(k) for k in SCOPE):
        return  # manual query remains available through the ordinary ACK history
    args = json.loads(cmd['args_json'])
    item = {k: cmd[k] for k in SCOPE}
    item.update(scanner=scanner, cmd_id=ack.cmd_id, action=cmd['action'],
                requested_band=args.get('band'), execute_at=cmd.get('execute_at'),
                status=ack.status, finished_at=finished_at, received_at=received_at,
                detail=ack.detail, raw=decode(ack.detail))
    name = key(config, cmd['registration_uid'])
    with r.pipeline(transaction=True) as pipe:
        pipe.hsetnx(name, scanner + '/' + ack.cmd_id, json.dumps(item, allow_nan=False))
        pipe.expire(name, TTL)
        pipe.execute()


def decode(detail):
    try:
        obj = json.loads(detail)
        json.dumps(obj, allow_nan=False)
        return obj if isinstance(obj, dict) else None
    except (TypeError, ValueError, RecursionError):
        return None


def forward(config, experiment, send):
    """One separate bounded batch. Keep a 48h copy even after HTTP acceptance."""
    if not all(experiment.get(k) for k in SCOPE) or experiment.get('state') not in ('running','wrapping_up'):
        return {}
    r = config.r
    name = key(config, experiment['registration_uid'])
    queued = r.hgetall(name)
    pending = {}
    errors = []
    for field in sorted(queued):
        if field.startswith('sent:') or 'sent:' + field in queued:
            continue
        item = json.loads(queued[field])
        if any(item[k] != experiment[k] for k in SCOPE):
            errors.append(field + ': registration mismatch')
            continue
        pending[field] = item
        if len(pending) == 12:
            break
    sent = 0
    if pending:
        ok, detail, _, _ = send([], experiment=experiment, ap_qos_reports=list(pending.values()))
        if ok:
            with r.pipeline(transaction=True) as pipe:
                pipe.hset(name, mapping={'sent:' + field: '1' for field in pending})
                pipe.expire(name, TTL)
                pipe.execute()
            sent = len(pending)
        else:
            errors.append(detail)
    return dict(sent_ap_qos_reports=sent, qos_upload_errors=errors)


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def edca(values):
    check(isinstance(values, dict) and set(values) == set(ACS), 'incomplete EDCA')
    result = {}
    for ac in ACS:
        v = values[ac]
        check(isinstance(v, dict), 'invalid EDCA')
        for k in ('cwmin','cwmax','aifsn','txop_limit_us'):
            check(type(v.get(k)) is int and v[k] >= 0, 'invalid ' + k)
        check('acm' in v and (v['acm'] is None or type(v['acm']) is bool), 'invalid ACM')
        w, limit = v['cwmin'] + 1, v['cwmax'] + 1
        check(1 < w <= limit and 1 <= v['aifsn'] <= 15, 'invalid contention parameters')
        ratio, remainder = divmod(limit, w)
        m = None if remainder or ratio & (ratio-1) else ratio.bit_length()-1
        result[ac] = dict(v, w=w, m=m)
    return result


def normalize(item):
    check(item.get('status') == 'ok', 'command failed')
    raw = decode(item.get('detail'))
    check(raw is not None and raw == item.get('raw'), 'invalid ACK detail')
    band = raw.get('band')
    check(band in BANDS and band == item.get('requested_band'), 'band mismatch')
    check(isinstance(raw.get('radio_id'), str) and raw['radio_id'].strip(), 'missing radio')
    stamp = datetime.fromisoformat(raw['observed_at'].replace('Z','+00:00'))
    check(stamp.utcoffset() == timedelta(0), 'expected UTC')
    check(isinstance(raw.get('bsses'), list) and raw['bsses'], 'missing BSS list')
    bsses = {}
    for b in raw['bsses']:
        mac = b['bssid'].lower()
        check(re.fullmatch(r'(?:[0-9a-f]{2}:){5}[0-9a-f]{2}', mac) and mac not in bsses,
              'invalid or duplicate BSSID')
        check(b['kind'] in ('fronthaul','backhaul') and b['ifname'], 'invalid BSS identity')
        check(type(b['wmm_enabled']) is bool, 'invalid WMM flag')
        bsses[mac] = dict(b, bssid=mac, edca=edca(b['edca']), source='advertised')
    own = raw['ap_transmit']
    check(isinstance(own['source'], str) and own['source'].strip(), 'missing AP source')
    return dict(scanner=item['scanner'], radio_id=raw['radio_id'], band=band,
                observed_at=stamp.isoformat(), bsses=list(bsses.values()),
                ap_transmit=dict(own, edca=edca(own['edca']), firmware_verified=False),
                warnings=raw.get('warnings', []))


def project(source, clips, save, quality):
    """Retain each ACK once, with all delivery occurrences. No inferred hold."""
    archive = source.archive
    manifest = archive['manifest']
    scope = dict(lab_id=manifest['site_id'], experiment_id=manifest['experiment_id'],
                 session_id=source.session_id,
                 registration_uid=archive.get('registration_meta', {}).get('registration_uid'))
    groups = {}
    for mi, measurement in enumerate(archive['measurements']):
        batch = measurement.get('raw') or {}
        items = batch.get('ap_qos_reports', [])
        if not isinstance(items, list):
            quality.append(dict(kind='ap_qos_invalid_batch', session_uid=source.session_uid,
                                measurement_index=mi))
            continue
        for ai, item in enumerate(items):
            prov = dict(member='measurements.json', measurement_index=mi, qos_index=ai,
                        measurement_id=measurement.get('measurement_id'),
                        forward_timing=batch.get('forward_timing'))
            exp = batch.get('experiment') or {}
            if (not isinstance(item, dict) or not isinstance(exp, dict)
                    or not scope['registration_uid'] or item.get('action') != 'ap.qos.get'
                    or not all(isinstance(item.get(k), str) and item[k] for k in ('scanner','cmd_id'))
                    or any(item.get(k) != v or exp.get(k) != v for k,v in scope.items())
                    or batch.get('lab_id', scope['lab_id']) != scope['lab_id']
                    or measurement.get('session_uid', source.session_uid) != source.session_uid):
                quality.append(dict(kind='ap_qos_unbound', session_uid=source.session_uid, **prov))
                continue
            groups.setdefault((item['scanner'],item['cmd_id']), []).append((item,prov))
    usable = 0
    for identity, occurrences in groups.items():
        item = occurrences[0][0]
        data = dict(ack=item, profiles=None)
        issues = []
        try:
            if any(other != item for other,_ in occurrences):
                data['conflicting_acks'] = [other for other,_ in occurrences if other != item]
                raise ValueError('conflicting ACKs')
            profiles = normalize(item)
            offset = (datetime.fromisoformat(profiles['observed_at'])-source.origin).total_seconds()
            check(0 <= offset < source.available_end, 'outside experiment')
            data['source_offset_sec'] = offset
            data['clip_positions'] = [dict(clip_id=c['clip_id'],
                dataset_offset_sec=c['dataset_start_sec']+offset-c['source_start_sec'])
                for c in clips if c['source_start_sec'] <= offset < c['source_end_sec']]
            if data['clip_positions']:
                data['profiles'] = profiles
                usable += 1
                for profile in profiles['bsses'] + [profiles['ap_transmit']]:
                    if any(v['m'] is None for v in profile['edca'].values()):
                        issues.append('nonbinary CW growth')
                    if profile.get('wmm_enabled') is False:
                        issues.append('WMM disabled')
            else:
                issues.append('outside selected clips')
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError) as exc:
            issues.append(str(exc))
        data['issues'] = sorted(set(issues))
        for _,prov in occurrences:
            rid = save('ap_qos', identity, data, prov)
        for issue in data['issues']:
            quality.append(dict(kind='ap_qos_quality', source_record_id=rid, detail=issue))
    return dict(ap_qos_records=len(groups), ap_qos_in_clip=usable) if groups else {}
