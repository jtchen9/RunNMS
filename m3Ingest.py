from typing import Any, Dict
import hashlib
import copy
import datetime as dt
import json
import math
import time
import re
from tools.scan_purpose import scan_purpose
from tools.ap_power_normalization import BeaconCatalog, normalize_measurements

from fastapi import APIRouter, Body, HTTPException, Request

import config
import utility
import m1Registry
from tools.upload_streams import EXPIRY_LUA, UPLOAD_SECONDS, append_upload

router = APIRouter()


SCHEMA = 'ax210-minute-report-1'


def dumps(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False)


def validate(report):
    if not isinstance(report, dict) or report.get('schema') != SCHEMA:
        raise ValueError('Unsupported monitor report schema')
    if not re.fullmatch(r'[a-f0-9]{32}', str(report.get('report_id', ''))):
        raise ValueError('Invalid report_id')
    if report.get('status') not in ('completed', 'partial', 'failed', 'interrupted',
                                   'restore_failed', 'analysis_failed', 'no_usable_frames', 'skipped_busy',
                                   'recovery_complete'):
        raise ValueError('Invalid survey status')
    for key in ('started_epoch', 'completed_epoch'):
        value = report.get(key)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise ValueError('Missing acquisition timestamp')
    if report['completed_epoch'] < report['started_epoch']:
        raise ValueError('Capture timestamps reversed')
    m = report.get('measurements')
    if not isinstance(m, dict) or m.get('schema') != 'ax210-monitor-survey-1' or m.get('normalization_applied') is not False:
        raise ValueError('Raw monitor measurements required')
    rows = m.get('entries')
    if not isinstance(rows, list) or len(rows) > 3000 or any(not isinstance(r, dict) for r in rows):
        raise ValueError('Invalid measurement entries')
    scan_purpose(report)
    dumps(report)  # Reject NaN/infinity anywhere, including nested statistics.
    return report


def verified_controller_primaries(report):
    manifest = report.get('capture_manifest')
    if not isinstance(manifest, dict) or not isinstance(manifest.get('captures'), list):
        return set()
    return {capture['primary_mhz'] for capture in manifest['captures']
            if isinstance(capture, dict) and capture.get('controller_primary') is True
            and capture.get('tuning_verified') is True and capture.get('capture_rc') == 0
            and type(capture.get('primary_mhz')) is int and 5000 < capture['primary_mhz'] < 5925
            and capture.get('width_mhz') == 20 and capture.get('center_mhz') == capture['primary_mhz']}


def normalize(report, catalog=None):
    validate(report)
    out = copy.deepcopy(report)
    # Never reject raw measurements just because AP tables need updating.
    try:
        catalog = catalog or BeaconCatalog()
        result = normalize_measurements(
            out['measurements'], catalog, controller_primaries=verified_controller_primaries(out))
    except Exception as exc:
        result = out['measurements']
        result['normalization_summary'] = {'error': str(exc), 'counts': {'normalization_unavailable': len(result['entries'])}}
        for row in result['entries']:
            row['normalization'] = {'status': 'normalization_unavailable'}
            row['normalized_rssi_0'] = row['normalized_rssi_1'] = None
    # Keep separate groups/rates rather than pooling possibly different powers.
    for row in result['entries']:
        for i in (0, 1):
            raw = row.get(f'rssi_{i}') or {}
            norm = row.get(f'normalized_rssi_{i}') or {}
            row[f'RSSI_{i}'] = raw.get('mean_power_dbm')
            row[f'normalized_RSSI_{i}'] = norm.get('mean_power_dbm')
        row['freq'] = row.get('reported_frequency_mhz')
        # Compatibility display only. No combining branches or inventing samples.
        row['signal'] = row['RSSI_0'] if row['RSSI_0'] is not None else row['RSSI_1']
        row['signal_basis'] = 'raw_chain0' if row['RSSI_0'] is not None else 'raw_chain1'
    out['measurements'] = result
    return out


def make_item(report, scanner, received_at):
    metadata = {k: v for k, v in report.items() if k != 'measurements'}
    metadata['normalization_summary'] = report['measurements'].get('normalization_summary', {})
    metadata['analysis_counts'] = report['measurements'].get('counts', {})
    metadata['analysis_errors'] = report['measurements'].get('errors', [])
    # NMS local time follows existing history format; epoch fields retain exact UTC.
    entries = beacon_entries(report['measurements']['entries'])
    first = min((r['first_epoch'] for r in entries), default=report['started_epoch'])
    when = dt.datetime.fromtimestamp(first).strftime('%Y-%m-%d-%H:%M:%S')
    return {'scanner': scanner, 'time': when, 'received_at': received_at,
            'time_format': '%Y-%m-%d-%H:%M:%S', 'iface': report.get('iface', ''),
            'entries': entries, 'monitor_report': metadata}


def beacon_entries(rows):
    """One BSSID/frequency observation, power-mean weighted by valid samples.

    Normalize each rate group first. Preserve groups and provenance so pooling
    never hides missing branches or a normalization exclusion.
    """
    groups = {}
    for row in rows:
        if row.get('subtype') == 8:
            groups.setdefault((row.get('bssid'), row.get('freq')), []).append(row)
    entries = []
    for (bssid, freq), variants in groups.items():
        out = {'bssid': bssid, 'freq': freq, 'ssid': variants[0].get('ssid', ''),
               'first_epoch': min(r['first_epoch'] for r in variants),
               'last_epoch': max(r['last_epoch'] for r in variants),
               'paired_samples': sum(r.get('paired_samples', 0) for r in variants),
               'measurement_groups': variants, 'aggregation': 'sample_weighted_linear_power_mean'}
        out['band'] = '2.4G' if 2400 <= freq < 2500 else '5G' if 5000 <= freq < 5925 else '6G' if 5925 <= freq < 7125 else 'unknown'
        out['channel'] = (14 if freq == 2484 else int((freq - 2407) / 5) if 2412 <= freq <= 2472
                          else int((freq - 5000) / 5) if 5000 <= freq < 5925
                          else int((freq - 5950) / 5) if 5955 <= freq <= 7115 else None)
        for chain in (0, 1):
            valid = [(r, r.get(f'rssi_{chain}') or {}) for r in variants]
            valid = [(r, s) for r, s in valid if s.get('samples', 0) > 0 and s.get('mean_power_dbm') is not None]
            count = sum(s['samples'] for r, s in valid)
            def mean(normalized=False):
                if not count:
                    return None
                values = [(r.get(f'normalized_RSSI_{chain}') if normalized else s['mean_power_dbm'], s['samples']) for r, s in valid]
                if any(v is None for v, n in values):
                    return None
                return 10 * math.log10(sum(10 ** (v / 10) * n for v, n in values) / count)
            out[f'RSSI_{chain}'] = mean()
            out[f'normalized_RSSI_{chain}'] = mean(True)
            out[f'samples_{chain}'] = count
        out['signal'] = out['RSSI_0'] if out['RSSI_0'] is not None else out['RSSI_1']
        out['signal_basis'] = 'raw_chain0' if out['RSSI_0'] is not None else 'raw_chain1'
        states = {r.get('normalization', {}).get('status', 'unknown') for r in variants}
        out['normalization_status'] = 'normalized' if states == {'normalized'} else ';'.join(sorted(states))
        entries.append(out)
    return entries


def chunks(item, limit):
    # Leave room for batch envelope/experiment metadata at northbound upload.
    parts, rows = [], []
    for entry in item['entries']:
        trial = {**item, 'entries': rows + [entry]}
        if len(dumps(trial).encode()) > limit:
            if not rows:
                raise ValueError('One monitor entry exceeds upload budget')
            parts.append({**item, 'entries': rows})
            rows = []
        rows.append(entry)
    parts.append({**item, 'entries': rows})
    for index, part in enumerate(parts):
        part['monitor_report'] = {**part['monitor_report'], 'part': index + 1, 'parts': len(parts)}
        if len(dumps(part).encode()) > limit + 128:
            raise ValueError('Monitor metadata exceeds upload budget')
    return parts


# Queue all parts and publish the latest summary together. The northbound
# sender retains the queued parts until the backend acknowledges delivery.
LATEST_TTL_SECONDS = 48 * 3600

ACCEPT_LUA = EXPIRY_LUA + '''
-- One expiring index per scanner. Inline scans and the monitor uploader
-- can interleave, so the latest summary alone cannot identify retries.
local now = tonumber(ARGV[5])
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now - tonumber(ARGV[3]))
if redis.call('ZSCORE', KEYS[3], ARGV[4]) then return 0 end
-- Also cover the last pre-upgrade report during a rolling deployment.
local latest = redis.call('GET', KEYS[2])
if latest and string.sub(latest, 1, string.len(ARGV[6])) == ARGV[6] then return 0 end
for i=8,#ARGV do
  redis.call('XADD', KEYS[1], '*', 'received_at', ARGV[1], 'payload_text', ARGV[i])
end
bound_upload(KEYS[1], KEYS[4], tonumber(ARGV[7]))
redis.call('ZADD', KEYS[3], ARGV[5], ARGV[4])
redis.call('EXPIRE', KEYS[3], ARGV[3])
redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[3])
return 1
'''


def accept(report, scanner, config, received_at, *, timing=None):
    validate(report)
    normalized = normalize(report)
    item = make_item(normalized, scanner, received_at)
    if timing is not None:
        item['monitor_report']['transport_timing'] = timing
    parts = chunks(item, max(1024, int(config.UPLOAD_BATCH_MAX_BYTES) - 20000))
    key = config.key_uplink_stream(scanner)
    # Prefix distinguishes new queue objects from historical raw entry lists.
    payloads = [dumps({'schema': SCHEMA, 'item': p}) for p in parts]
    timing_fields = {k: report[k] for k in (
        'trigger', 'purpose', 'scheduled_epoch', 'started_epoch', 'completed_epoch',
        'generated_epoch', 'survey_timing') if k in report}
    if timing is not None:
        timing_fields['transport_timing'] = timing
    # Keep report_id first so Lua can check the compact prefix without decoding
    # thousands of observations on every upload.
    prefix = dumps({'report_id': report['report_id']})[:-1] + ','
    summary = dumps({'report_id': report['report_id'], **timing_fields, 'status': report['status'],
                     'restore_ok': report.get('restore_ok'), 'received_at': received_at,
                     'entries': len(item['entries']), 'parts': len(parts),
                     'paired_samples': sum(r.get('paired_samples', 0) for r in item['entries']),
                     'normalization': normalized['measurements'].get('normalization_summary', {}),
                     'observations': [{k: r.get(k) for k in ('bssid', 'ssid', 'freq', 'RSSI_0', 'RSSI_1',
                         'normalized_RSSI_0', 'normalized_RSSI_1', 'samples_0', 'samples_1',
                         'paired_samples', 'normalization_status')} for r in item['entries']]})
    inserted = config.r.eval(
        ACCEPT_LUA, 4, key, 'nms:monitor:latest:' + scanner, 'nms:monitor:recent:' + scanner,
        config.KEY_EXPERIMENT_REGISTRY + ':preparation:active',
        received_at, summary, LATEST_TTL_SECONDS, report['report_id'], time.time(), prefix,
        UPLOAD_SECONDS, *payloads)
    return {'status': 'accepted', 'report_id': report['report_id'], 'duplicate': inserted == 0,
            'parts': len(parts)}

@router.get('/scan/capabilities', tags=['3 Southbound Ingest (Pi→NMS)'])
def scan_capabilities():
    try:
        catalog = BeaconCatalog()
        tables = sorted(catalog.snapshots)
        error = ''
    except Exception as exc:
        tables, error = [], str(exc)
    return {'monitor_report': SCHEMA, 'ap_tables': tables, 'table_error': error}


@router.post('/ingest_monitor/{scanner}', tags=['3 Southbound Ingest (Pi→NMS)'])
async def ingest_monitor(scanner: str, request: Request):
    m1Registry.require_whitelisted(scanner)
    body = await request.body()
    received = time.time()
    received_at = utility.local_ts()
    timing = {'nms_received_epoch': received}
    try:
        sent = float(request.headers.get('X-Scan-Send-Epoch', ''))
        if math.isfinite(sent) and sent > 0:
            timing['send_attempt_epoch'] = sent
    except ValueError:
        pass  # Legacy uploader or missing timing: keep the original observation.
    if len(body) > 2_000_000:
        raise HTTPException(413, 'Monitor report exceeds 2 MB')
    try:
        report = json.loads(body)
        if isinstance(report, dict) and "move2scan" in report:
            raise ValueError("Only the mobility solver may attach a synchronized pose")
        receipt = accept(report, scanner, config, received_at, timing=timing)
    except (ValueError, TypeError, KeyError) as exc:
        raise HTTPException(422, str(exc))
    return receipt


@router.get('/scan/monitor/latest/{scanner}', tags=['3 Southbound Ingest (Pi→NMS)'])
def latest_monitor_report(scanner: str):
    m1Registry.require_whitelisted(scanner)
    value = config.r.get('nms:monitor:latest:' + scanner)
    result = json.loads(value) if value else {'status': 'no_monitor_report'}
    result['pending_uplink'] = config.r.xlen(config.key_uplink_stream(scanner))
    return result


# ===================
# 3) Ingest (opaque payload queued for uplink)
# ===================
@router.post("/ingest/{scanner}", tags=["3 Southbound Ingest (Pi→NMS)"])
async def ingest(
    scanner: str,
    payload: bytes = Body(
        ...,
        media_type="application/octet-stream",
        description="Opaque payload (JSON/CSV/binary). NMS will not parse.",
    ),
    request: Request = ...,
) -> Dict[str, Any]:
    m1Registry.require_whitelisted(scanner)

    body = payload
    received_at = utility.local_ts()
    size = len(body)
    sha256 = hashlib.sha256(body).hexdigest()

    try:
        payload_text = body.decode("utf-8")
    except Exception:
        raise HTTPException(status_code=400, detail="payload must be utf-8 JSON text")

    key = config.key_uplink_stream(scanner)
    append_upload(
        config, key,
        {
            "received_at": received_at,
            "size": str(size),
            "sha256": sha256,
            "payload_text": payload_text,
        },
        maxlen=config.UPLINK_MAXLEN,
    )

    config.r.sadd(config.KEY_REGISTRY, scanner)
    config.r.hset(config.key_scanner_meta(scanner), mapping={"last_seen": received_at})

    return {
        "status": "accepted",
        "scanner": scanner,
        "queued_in": key,
        "bytes": size,
        "sha256": sha256,
        "received_at": received_at,
    }
