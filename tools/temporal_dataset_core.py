"""Synchronized temporal source loading and ordered clips (standard library).

AP traffic normalization uses fixture-ap-contract-v0 until feasibility is confirmed.
Real DataLake archives support independent robot association evidence and raw AP
retention; they never impersonate the provisional AP measurement schema.
"""
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from pathlib import Path, PurePosixPath
import hashlib
import json
import math
import zipfile

MAX_BYTES = 512 * 1024 * 1024
SOURCE_SCHEMA = 'fixture-ap-contract-v0'


def require(ok, message):
    if not ok:
        raise ValueError(message)


def canonical(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def loads(raw):
    def fail(value):
        raise ValueError('Nonfinite JSON value: ' + value)
    result = json.loads(raw, parse_constant=fail)
    canonical(result)  # Also catches overflowing JSON exponents.
    return result


def number(value):
    return type(value) in (int, float) and math.isfinite(value)


def parse_time(value):
    t = datetime.fromisoformat(value)
    require(t.tzinfo is not None, 'Explicit timezone required')
    return t


def window(w, origin):
    a = (parse_time(w['start']) - origin).total_seconds()
    b = (parse_time(w['end']) - origin).total_seconds()
    require(a < b and number(w['elapsed_sec']) and w['elapsed_sec'] > 0, 'Invalid measurement window')
    require(abs(a-w['start_offset_sec']) < 1e-6 and abs(b-w['end_offset_sec']) < 1e-6,
            'Absolute and relative source clocks disagree')
    # Monotonic elapsed may differ from wall-clock span; never silently replace it.
    return a, b


@dataclass
class Source:
    path: Path
    sha256: str
    meta: dict
    reports: list
    statuses: list
    deliveries: list
    assumptions: list
    identity: dict
    lineage: dict
    references: dict
    original_records: list
    archive: dict = None

    @property
    def origin(self):
        return parse_time(self.meta['window']['start'])

    @property
    def session_id(self):
        return self.archive['manifest']['session_id'] if self.archive else self.reports[0]['session_id']

    @property
    def session_uid(self):
        return self.archive['manifest']['session_uid'] if self.archive else self.session_id

    @property
    def available_end(self):
        return self.meta['duration_sec']


def unique_reports(rows):
    found = {}
    for row in rows:
        rid = row['report_id']
        require(rid not in found or found[rid] == row, 'Conflicting duplicate report: ' + rid)
        found[rid] = row
    return list(found.values())


def read_source(path):
    path = Path(path)
    with zipfile.ZipFile(path) as z:
        names = z.namelist()
        require(len(names) == len(set(names)), 'Duplicate ZIP members')
        require(all(not PurePosixPath(n).is_absolute() and '..' not in PurePosixPath(n).parts
                    and '\\' not in n and ':' not in n for n in names), 'Unsafe ZIP path')
        require(sum(x.file_size for x in z.infolist()) <= MAX_BYTES, 'Source too large')
        if 'source_manifest.json' in names:
            return read_archive(path, z)
        manifest = loads(z.read('manifest.json'))
        require(set(names) == set(manifest) | {'manifest.json'}, 'Fixture inventory mismatch')
        for n, digest in manifest.items():
            require(hashlib.sha256(z.read(n)).hexdigest() == digest, 'Fixture hash mismatch: ' + n)
        def doc(n):
            return loads(z.read(n))
        def rows(n):
            return [loads(line) for line in z.read(n).splitlines() if line.strip()]
        meta = doc('fixture.json')
        require(meta['schema'] == 'synthetic-ap-fixture-v0' and meta['synthetic'] is True,
                'Only the declared synthetic AP fixture adapter is implemented')
        reports = unique_reports(rows('ap_minute_reports.jsonl'))
        statuses = unique_reports(rows('ap_status_reports.jsonl'))
        require(bool(reports), 'No AP reports')
        require(number(meta['duration_sec']) and meta['duration_sec'] > 0, 'Invalid source duration')
        require(abs((parse_time(meta['window']['end'])-parse_time(meta['window']['start'])).total_seconds()-meta['duration_sec']) < 1e-6,
                'Source duration mismatch')
        first = reports[0]
        require(len({x['report_id'] for x in reports+statuses}) == len(reports)+len(statuses), 'Reused report ID across report kinds')
        for row in reports+statuses:
            require(row['schema'] == SOURCE_SCHEMA and row['synthetic'] is True, 'Unsupported AP mapper/schema')
            require(all(row[k] == first[k] for k in ('site_id','experiment_id','session_id')), 'Mixed source identity')
        refs = dict(planned_commands=rows('source/planned_commands.jsonl'),
                    generation_labels=rows('generation_reference_NOT_LEARNER_INPUT.jsonl'))
        return Source(path, hashlib.sha256(path.read_bytes()).hexdigest(), meta, reports, statuses,
                      rows('delivery_trace.jsonl'), doc('assumptions.json'), doc('source/identity.json'),
                      doc('source/provenance.json'), refs, rows('source/ap_records.jsonl'))


def load_sources(paths):
    require(bool(paths), 'Select at least one source ZIP')
    sources = {}
    identity = None
    for path in paths:
        s = read_source(path)
        pair = tuple((s.archive['manifest'] if s.archive else s.reports[0])[k] for k in ('site_id','experiment_id'))
        identity = identity or pair
        require(pair == identity, 'Only sessions of the same site and experiment may be merged')
        require(s.session_id not in sources, 'Select only one ZIP/version per session')
        sources[s.session_id] = s
    require(len({bool(s.archive) for s in sources.values()}) == 1, 'Do not mix real archives and synthetic fixtures')
    return sources


def plan_clips(sources, entries=()):
    if not entries:
        require(len(sources) == 1, 'Multiple sessions require ordered CLIPS')
        s = next(iter(sources.values()))
        entries = [(s.session_id, 0, s.available_end)]
    clips = []; used = {}; cursor = 0
    for sid, a, duration in entries:
        require(sid in sources, 'Unknown session')
        s = sources[sid]
        require(number(a) and number(duration) and 0 <= a and duration > 0 and a+duration <= s.available_end,
                'Clip outside available source')
        b = a+duration
        require(all(b <= x or a >= y for x,y in used.setdefault(sid, [])), 'Overlapping clips of one session')
        used[sid].append((a,b))
        clips.append(dict(clip_id=f'clip_{len(clips)+1:03d}',session_id=sid,session_uid=s.session_uid,
            source_origin=s.origin.isoformat(),source_start_sec=a,source_end_sec=b,
            dataset_start_sec=cursor,dataset_end_sec=cursor+duration,duration_sec=duration,
            boundary_before=bool(clips),continuity_with_previous=False))
        cursor += duration
    return clips


def interval_mapping(a, b, clip):
    x,y = max(a,clip['source_start_sec']),min(b,clip['source_end_sec'])
    if x >= y:
        return None
    shift = clip['dataset_start_sec']-clip['source_start_sec']
    return dict(source_start_sec=a,source_end_sec=b,overlap_start_sec=x,overlap_end_sec=y,
                dataset_start_sec=x+shift,dataset_end_sec=y+shift,
                truncated_start=x>a,truncated_end=y<b)


def archive_time(value):
    """DataLake local timestamps have the documented Asia/Taipei UTC+08 basis."""
    try:
        return parse_time(value)
    except ValueError:
        return datetime.strptime(value, '%Y-%m-%d-%H:%M:%S').replace(
            tzinfo=timezone(timedelta(hours=8)))


def read_archive(path, z):
    manifest = loads(z.read('source_manifest.json'))
    require(manifest.get('schema_version') == 'datalake-radiomap-source-v1', 'Unsupported DataLake source schema')
    entries = manifest['files']
    names = [e['path'] for e in entries]
    require(len(names) == len(set(names)) and set(z.namelist()) == set(names) | {'source_manifest.json'}, 'Source inventory mismatch')
    for e in entries:
        raw = z.read(e['path'])
        require(len(raw) == e['bytes'] and hashlib.sha256(raw).hexdigest() == e['sha256'], 'Source hash/size mismatch')
    docs = {n: loads(z.read(n + '.json')) for n in ('session_meta','archive_meta','registration_meta','frames','measurements')}
    for key in ('site_id','experiment_id','session_id','session_uid'):
        require(isinstance(manifest.get(key),str) and manifest[key], 'Missing source identity')
        for n in ('session_meta','archive_meta','registration_meta'):
            require(docs[n].get(key) in (None, manifest[key]), 'Conflicting archive identity')
    require(all(isinstance(docs[n],list) for n in ('frames','measurements')), 'Source arrays required')
    start = archive_time(docs['session_meta'].get('start_at') or docs['archive_meta']['start_at'])
    # Never include finalization/wrap-up as experiment time by default.
    end = min(archive_time(docs['session_meta'].get('end_at') or docs['archive_meta']['to_time']),
              archive_time(docs['archive_meta']['to_time']))
    require(end > start, 'Invalid source extent')
    meta = dict(window=dict(start=start.isoformat(),end=end.isoformat()),duration_sec=(end-start).total_seconds())
    # Retain only the sheet verified against this source manifest.
    if 'CommandSheet.csv' in names:
        docs['command_sheet'] = z.read('CommandSheet.csv')
    docs['manifest'] = manifest
    return Source(path,hashlib.sha256(path.read_bytes()).hexdigest(),meta,[],[],[],[],
                  docs['archive_meta'].get('device_identity_snapshot') or {},{}, {},[],docs)


def epoch_iso(value):
    if not number(value) or value <= 0:
        return None
    try:
        return datetime.fromtimestamp(value, timezone.utc).isoformat()
    except (ValueError, OverflowError, OSError):
        return None


def collection_timing(t):
    """No receipt/schedule fallback; elapsed remains independent of wall span."""
    t = t if isinstance(t, dict) else {}
    a,b = epoch_iso(t.get('started_epoch')),epoch_iso(t.get('completed_epoch'))
    elapsed = t.get('elapsed_sec')
    missing = any(t.get(k) is None for k in ('started_epoch','completed_epoch','elapsed_sec'))
    good = bool(a and b and number(elapsed) and elapsed >= 0 and t['completed_epoch'] >= t['started_epoch'])
    # An explicitly reported wall-clock jump cannot support reliable placement.
    if t.get('clock_state') == 'repeated_window' or t.get('clock_step_sec', 0) != 0:
        good = False
    return dict(collection_started_at=a,collection_completed_at=b,
                collection_elapsed_sec=elapsed if number(elapsed) else None,
                observed_at=b if good else None,
                timing_quality='collection_window' if good else ('missing' if missing else 'invalid'))
