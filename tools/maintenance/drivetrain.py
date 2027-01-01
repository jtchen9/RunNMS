"""Offline advisory only. All timestamps in the trace use the NMS local clock."""
from collections import deque
from datetime import datetime
import json
import math

from . import mobility_history as history


def movements(paths, robot, reject_before=''):
    """Prefer direct guard telemetry, including aborted moves without a solve."""
    rows = {}
    for path in paths:
        with path.open(encoding='utf-8-sig') as stream:
            for line in stream:
                x = json.loads(line)
                if x['scanner'] == robot and x['event'] in ('mobility_report_received', 's3_pose_solved'):
                    if reject_before and x['logged_at'][:19] <= reject_before:
                        raise ValueError('Select only traces after component replacement')
                    rows[x['logged_at'], x['trace_id'], x['event']] = x['data']
    reports, seen = {}, set()
    for (stamp, trace, event), data in sorted(rows.items()):
        if event == 'mobility_report_received':
            reports[trace] = data
        report = reports.get(trace, {})
        io = report.get('motion_io') or {}
        code = report.get('last_error_code') or ''
        if (io.get('gyro_integration_valid') is False or io.get('faults')
                or code not in ('', 'FORWARD_YAW_EXCEEDED')
                or (report.get('last_command_args') or {}).get('move_profile', 'default') != 'default'):
            continue
        guard = io.get('forward_yaw') or {}
        if event == 'mobility_report_received':
            if not guard or 'signed_deg' not in guard or io.get('gyro_integration_valid') is not True:
                continue
            peak = guard.get('peak_deg')
            if guard.get('aborted'):
                peak = max(abs(guard.get('signed_deg') or 0), peak or 0)
        else:
            m = data.get('movement_evidence') or {}
            if guard or m.get('skipped') or not m.get('distance_m'):
                continue
            peak = m.get('max_move_yaw_deg')
        if type(peak) not in (float, int) or not math.isfinite(peak):
            continue
        key = (trace, report.get('last_command_received_ts') or stamp)
        if key not in seen:
            seen.add(key)
            yield stamp, abs(peak)


def evaluate(samples, margins, baseline, failures):
    window = deque(maxlen=100)
    low = bool(margins) and sum(margins)/2 < 2 or bool(baseline and sum(margins) <= .7*sum(baseline) + 1e-9)
    flags = {}
    for stamp, peak in samples:
        window.append((stamp, peak))
        if peak >= 10:
            flags.setdefault('warning', stamp)
            if low:
                flags.setdefault('combined', stamp)
            if sum(y >= 10 for _, y in window) >= 2:
                flags.setdefault('repeat', stamp)
        if peak >= 25:
            flags.setdefault('stop', stamp)
    confirmed, suspected = set(), set()
    for f in failures:
        key = f['registration_uid']
        if f.get('mechanical_failure') is True:
            confirmed.add(key)
        elif f.get('mechanical_failure') is None and f.get('suspected_mechanical') is True:
            suspected.add(key)
    reasons = []
    if low:
        reasons.append('low margin')
    if confirmed or suspected:
        reasons.append(f'{len(confirmed)} confirmed, {len(suspected)} suspected incidents')
    service = bool(confirmed or len(suspected) >= 2 or flags.keys() & {'combined','repeat','stop'})
    status = 'SERVICE' if service else 'WATCH' if reasons or flags else 'NORMAL' if samples else 'PENDING'
    return dict(status=status, reasons=reasons, first=flags, moves=len(window),
                warnings=sum(y >= 10 for _, y in window), severe=sum(y >= 25 for _, y in window),
                peak=max((y for _, y in window), default=None), margins=margins, baseline=baseline)


def assess(paths, robot, entry, mode):
    original = history.read_history()
    from copy import deepcopy
    data = deepcopy(original)

    def commit():
        if history.read_history() != original:
            raise RuntimeError('Maintenance file changed. Stop NMS and retry.')
        history.save_history(data)

    changes = [e for e in data.get('component_replacements', []) if e['robot'] == robot]
    epoch = changes[-1]['recorded_at'] if changes else ''
    records = data.setdefault('drivetrain', {}).setdefault(robot, {})
    state = records.setdefault(epoch or 'original', {'history': [], 'window': []})
    turning = entry['drivetrain']['turning']
    margins = [float(turning[d+'_stop_margin_deg']) for d in ('cw','ccw')]
    if not all(math.isfinite(x) for x in margins):
        raise ValueError('Invalid margins')
    if mode == 'baseline':
        when = datetime.fromisoformat(entry['calibrated_at_utc'].replace('Z','+00:00'))
        if epoch and when.astimezone().strftime('%Y-%m-%d-%H:%M:%S') <= epoch:
            raise ValueError('Complete fresh calibration after recording replacement first')
        if 'baseline' in state or min(margins) <= 0:
            raise ValueError('Baseline already set or margins invalid')
        state.update(baseline=margins, calibrated_at=entry['calibrated_at_utc'])
        commit()
        print('Healthy baseline saved', robot, margins)
        return
    # A dated inspection may close an alert without changing component counters.
    cutoff = max(epoch, state.get('cleared_at', ''))
    old = {t:y for t,y in state['window'] if t[:19] > cutoff}
    if epoch and 'baseline' not in state:
        margins = None  # Old registry values may still describe retired parts.
    incoming = dict(movements(paths, robot, epoch if mode == 'calibration' else ''))
    fresh = {t:y for t,y in incoming.items() if t[:19] > cutoff and t > state.get('through','')}
    failures = [f for f in data.get('failures', []) if f['robot']==robot and f['stopped_at'] > cutoff]
    samples = sorted({**old, **fresh}.items())
    # Preserve the earliest crossing even when it rolls out of the final window.
    result = evaluate(samples, margins, state.get('baseline'), failures)
    first = {k:v for k,v in state.get('first', {}).items() if v[:19] > cutoff}
    for name, stamp in result['first'].items():
        first.setdefault(name, stamp)
    if result['status'] == 'SERVICE' or state.get('service_at','') > cutoff:
        if not any(f.get('mechanical_failure') is True for f in failures):
            result['reasons'].append('inspect before unattended use')
    if state.get('service_at','') > cutoff:
        result['status'] = 'SERVICE'
    result['first'] = first
    if epoch and 'baseline' not in state:
        result['reasons'].append('post-replacement baseline pending')
        if result['status'] == 'NORMAL':
            result['status'] = 'PENDING'
    totals = data.get('component_totals', {}).get(robot, {})
    result['workload'] = {p:totals.get(p) for p in ('motor','wheel')}
    print('Drive', result['status'], 'new', len(fresh), 'window', result['moves'],
          '>=10/25', result['warnings'], result['severe'], 'peak', result['peak'],
          'CW/CCW', margins, 'baseline', result['baseline'], 'moves motor/wheel',
          [(v or {}).get('move_count') for v in result['workload'].values()],
          *result['reasons'], result['first'])
    if mode == 'analysis':
        return
    if samples:
        state['through'] = samples[-1][0]
    state['first'] = first
    state['window'] = samples[-100:]
    result['through'] = state.get('through')
    if result['status']=='SERVICE' and state.get('service_at','') <= cutoff:
        state['service_at'] = datetime.now().strftime('%Y-%m-%d-%H:%M:%S')
    if fresh or not state['history'] or state['history'][-1]['assessment'] != result:
        state['history'].append(dict(at=datetime.now().isoformat(timespec='seconds'),
                                     traces=[p.name for p in paths], assessment=result))
        commit()
