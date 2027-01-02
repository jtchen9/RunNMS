"""Compact matched robot executions. Never derive motion from a scheduled target."""
import hashlib
import json
import math
from datetime import datetime, timezone

TTL = 48 * 3600


def epoch(t):
    return type(t) in (float, int) and math.isfinite(t) and t > 0


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat() if epoch(t) else None


def compact(scanner, scope, report):
    action = report.get('last_command')
    if not scope or not scope.get('registration_uid') or not scope.get('experiment_id'):
        return None
    io = report.get('motion_io') or {}
    legs = io.get('turn_legs') or []
    if not action or (action == 'mobility.report.location' and not legs
                      and io.get('stationary_short_move') is not True):
        return None
    move = (report.get('last_location_result') or {}).get('movement_evidence') or {}
    scan = report.get('move2scan_evidence') or {}
    status = report.get('last_exec_status')
    stopped = report.get('motor_stop_confirmed') is True
    start = report.get('last_command_received_ts')
    finish = report.get('last_command_finished_ts')
    motion = scan.get('motion_finished_epoch')
    # Receipt bounds the start conservatively. Prefer the stop before inline
    # scanning, so a replacement scan is not lost to camera/report latency.
    end = basis = None
    if stopped and epoch(start) and epoch(finish) and start <= finish:
        end, basis = finish, 'command_finished'
        if epoch(motion) and start <= motion <= finish:
            end, basis = motion, 'motion_finished'
    completed = status == 'completed' and stopped
    translation = rotation = None
    if completed and type(move.get('skipped')) is bool:
        translation = not move['skipped']
    if any(leg.get('measurement_status') == 'valid' and
           type(leg.get('measured_deg')) in (float, int) and abs(leg['measured_deg']) > 0
           for leg in legs):
        rotation = True
    elif completed and not legs and move.get('pre_kind') == move.get('post_kind') == 'none':
        rotation = False
    # A failed or incomplete execution can have moved even without a scan.
    effect = ('moved' if True in (translation, rotation) else
              'stationary' if translation is False and rotation is False else 'unknown')
    uid = scope['registration_uid']
    cmd = scan.get('command_id') or scope.get('execution_id')
    if not cmd:
        return None
    attempt = scan.get('attempt', 0)
    identity = [uid, scanner, cmd, attempt]
    return dict(event_id=hashlib.sha256(json.dumps(identity).encode()).hexdigest(),
                registration_uid=uid, experiment_id=scope['experiment_id'], scanner=scanner,
                command_id=cmd, attempt=attempt, action=action, execution_status=status,
                error_code=report.get('last_error_code') or None, motion_effect=effect,
                translation_executed=translation, rotation_executed=rotation,
                motor_stop_confirmed=stopped, motion_start_utc=iso(start),
                start_basis='command_received', motion_end_utc=iso(end), end_basis=basis,
                scan_report_id=scan.get('report_id'))


def key(config, uid):
    return config.KEY_PREFIX + 'movement:' + uid


def preserve(config, scanner, scope, report):
    item = compact(scanner, scope, report)
    if item:
        name = key(config, item['registration_uid'])
        with config.r.pipeline(transaction=True) as pipe:
            # A successful status POST does not prove DataLake retained a new
            # nested field. Keep a short local recovery copy after delivery.
            value = json.dumps(item, allow_nan=False)
            pipe.hsetnx(name + ':history', item['event_id'], value)
            pipe.expire(name + ':history', TTL)
            pipe.hsetnx(name, item['event_id'], value)
            pipe.expire(name, TTL)
            pipe.execute()


def attach(config, snapshot):
    exp = snapshot.get('experiment') or {}
    uid = exp.get('registration_uid')
    if not uid or exp.get('state') not in ('running', 'wrapping_up'):
        return None
    name = key(config, uid)
    pending = config.r.hgetall(name)
    items = []
    for field, value in pending.items():
        item = json.loads(value)
        if (item['registration_uid'] == uid and item['experiment_id'] == exp['experiment_id']
                and item['event_id'] == field):
            items.append(item)
        if len(items) == 32:
            break
    if items:
        snapshot['nms_status']['movement_evidence'] = items
        return name, [item['event_id'] for item in items]


def project(source, clips, save):
    """Deduplicate deliveries, retaining all source occurrences and unclipped times."""
    archive = source.archive
    uid = archive['session_meta'].get('registration_uid')
    seen = {}
    for fi, frame in enumerate(archive['frames']):
        snap = frame.get('snapshot') or {}
        for i, item in enumerate((snap.get('nms_status') or {}).get('movement_evidence', [])):
            if (not uid or item['registration_uid'] != uid
                    or item['experiment_id'] != archive['manifest']['experiment_id']
                    or (snap.get('experiment') or {}).get('registration_uid') != uid
                    or archive.get('registration_meta', {}).get('registration_uid') not in (None, uid)):
                raise ValueError('Movement registration mismatch')
            rid = save('movement', item['event_id'], item,
                       dict(member='frames.json', frame_index=fi, movement_index=i))
            seen[rid] = item
    rows = []
    for rid, item in seen.items():
        a, b = [(datetime.fromisoformat(item[k])-source.origin).total_seconds()
                if item[k] else None for k in ('motion_start_utc', 'motion_end_utc')]
        for c in clips:
            if ((a is not None and a >= c['source_end_sec']) or
                    (b is not None and b < c['source_start_sec'])):
                continue
            shift = c['dataset_start_sec'] - c['source_start_sec']
            rows.append(dict(item, source_record_id=rid, session_id=source.session_id,
                             session_uid=source.session_uid, clip_id=c['clip_id'], synthetic=False,
                             start_offset_sec=None if a is None else a + shift,
                             end_offset_sec=None if b is None else b + shift))
    return sorted(rows, key=lambda x: (x['clip_id'], x['start_offset_sec'] or 0, x['event_id']))
