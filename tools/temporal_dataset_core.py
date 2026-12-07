"""Temporal dataset input validation and ordered clipping. Standard library only.

Offsets are seconds from each session's scheduled start. Source calendar times
remain provenance; no simulated calendar is assigned here.
"""
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path, PurePosixPath
import hashlib
import json
import math
import zipfile

SOURCE_SCHEMA = 'datalake-radiomap-source-v1'  # Existing shared DataLake download.
REQUIRED = {'CommandSheet.csv', 'registration_meta.json', 'session_meta.json',
            'archive_meta.json', 'preparation_events.jsonl', 'frames.json',
            'events.json', 'measurements.json', 'summary.json'}
IDENTITY = ('site_id', 'experiment_id', 'session_id', 'session_uid')


@dataclass(frozen=True)
class Clip:
    session_id: str
    source_start_sec: float
    duration_sec: float


@dataclass
class Source:
    path: Path
    manifest: dict
    session: dict
    archive: dict
    measurements: list
    traffic_events: list
    command_csv: bytes
    sha256: str

    @property
    def session_id(self):
        return self.manifest['session_id']

    @property
    def origin(self):
        return parse_time(self.session.get('start_at'), self.session.get('time_format'))

    @property
    def planned_duration(self):
        return (parse_time(self.session.get('end_at'), self.session.get('time_format')) - self.origin).total_seconds()

    @property
    def available_end(self):
        end = self.archive.get('saved_through') if self.archive.get('partial') else self.archive.get('to_time')
        return (parse_time(end, self.archive.get('time_format')) - self.origin).total_seconds()


def parse_time(value, fmt=None):
    if not isinstance(value, str) or not value:
        raise ValueError('Missing recorded timestamp')
    try:
        return datetime.strptime(value, fmt or '%Y-%m-%d-%H:%M:%S')
    except ValueError as exc:
        raise ValueError(f'Invalid recorded timestamp: {value}') from exc


def _json(z, name):
    return json.loads(z.read(name).decode('utf-8-sig'))


def _check_identity(obj, manifest, label, required=False):
    for key in IDENTITY:
        if (required or obj.get(key) is not None) and obj.get(key) != manifest.get(key):
            raise ValueError(f'{label}: conflicting {key}')


def read_source(path):
    """Verify the source package; retain traffic only, not RSSI or pose records."""
    path = Path(path)
    with zipfile.ZipFile(path) as z:
        names = z.namelist()
        if len(names) != len(set(names)):
            raise ValueError('ZIP has duplicate members')
        for name in names:
            p = PurePosixPath(name)
            if p.is_absolute() or '..' in p.parts or '\\' in name or ':' in name:
                raise ValueError(f'Unsafe ZIP member: {name}')
        if 'source_manifest.json' not in names:
            raise ValueError('Use DataLake Download dataset source, not the Event/Report ZIP')
        manifest = _json(z, 'source_manifest.json')
        if manifest.get('schema_version') != SOURCE_SCHEMA:
            raise ValueError('Unsupported source schema')
        if not all(isinstance(manifest.get(k), str) and manifest[k] for k in IDENTITY):
            raise ValueError('Missing source identity')
        files = manifest.get('files', [])
        paths = [r['path'] for r in files]
        if len(paths) != len(set(paths)) or not REQUIRED <= set(paths):
            raise ValueError('Incomplete or duplicate manifest file list')
        if set(names) != set(paths) | {'source_manifest.json'}:
            raise ValueError('ZIP members differ from manifest')
        for entry in files:
            h, size = hashlib.sha256(), 0
            with z.open(entry['path']) as f:
                for chunk in iter(lambda: f.read(1024 * 1024), b''):
                    h.update(chunk); size += len(chunk)
            if size != entry['bytes'] or h.hexdigest() != entry['sha256']:
                raise ValueError(f"Hash/size mismatch: {entry['path']}")
        session, archive, registration, summary = [_json(z, n + '.json') for n in
                                                  ('session_meta', 'archive_meta', 'registration_meta', 'summary')]
        for label, obj in [('session', session), ('archive', archive), ('registration', registration), ('summary', summary)]:
            _check_identity(obj, manifest, label, required=True)
        if archive != manifest.get('archive_snapshot'):
            raise ValueError('Archive snapshot mismatch')
        if manifest.get('command_csv_path') != 'CommandSheet.csv':
            raise ValueError('Unsupported command CSV path')
        command = z.read('CommandSheet.csv')
        command_hash = hashlib.sha256(command).hexdigest()
        if command_hash != manifest.get('command_csv_sha256'):
            raise ValueError('Command CSV hash mismatch')
        for obj in (session, registration):
            if obj.get('registration_uid') != manifest.get('registration_uid'):
                raise ValueError('Registration UID mismatch')
            script_hash = obj.get('public_validation', {}).get('script_hash')
            if script_hash and script_hash.removeprefix('sha256:') != command_hash:
                raise ValueError('Registration script hash mismatch')
        traffic_measurements, traffic_events = [], []
        for kind in ('frames', 'events', 'measurements'):
            records = _json(z, kind + '.json')
            if not isinstance(records, list) or len(records) != manifest.get('counts', {}).get(kind):
                raise ValueError(f'{kind}: record count mismatch')
            for rec in records:
                _check_identity(rec, manifest, kind)
                if kind == 'events':
                    if str(rec.get('type', '')).startswith('traffic.') or rec.get('target_type') == 'traffic':
                        traffic_events.append(rec)
                elif kind == 'measurements':
                    raw = rec.get('raw') or {}
                    # Do not carry items, scan summaries, frames, locations or RSSI.
                    temporal = {k: raw.get(k, []) for k in ('ap_traffic_reports', 'iperf3_sessions')}
                    if any(temporal.values()):
                        traffic_measurements.append({k: rec.get(k) for k in ('measurement_id', 'time_local')} | {'raw': temporal})
        for line in z.read('preparation_events.jsonl').decode('utf-8-sig').splitlines():
            if line.strip():
                rec = json.loads(line)
                _check_identity(rec, manifest, 'preparation')
                if rec.get('registration_uid') is not None and rec['registration_uid'] != manifest.get('registration_uid'):
                    raise ValueError('Preparation registration UID mismatch')
    with path.open('rb') as f:
        digest = hashlib.file_digest(f, 'sha256').hexdigest() if hasattr(hashlib, 'file_digest') else None
    if digest is None:  # Python 3.10
        h = hashlib.sha256()
        with path.open('rb') as f:
            for chunk in iter(lambda: f.read(1024 * 1024), b''): h.update(chunk)
        digest = h.hexdigest()
    source = Source(path, manifest, session, archive, traffic_measurements, traffic_events, command, digest)
    if source.planned_duration <= 0 or source.available_end <= 0:
        raise ValueError('Source has no positive experiment/recording interval')
    return source


def load_sources(workspace, expected_site='', expected_experiment=''):
    paths = sorted(Path(workspace).glob('dataset_source_*.zip'))
    if not paths:
        raise ValueError('Put dataset_source_*.zip files in the workspace root')
    sources = {}
    for path in paths:
        src = read_source(path)
        site, experiment = src.manifest['site_id'], src.manifest['experiment_id']
        expected_site = expected_site or site
        expected_experiment = expected_experiment or experiment
        if (site, experiment) != (expected_site, expected_experiment):
            raise ValueError('All source ZIPs must have the same site and experiment name')
        if src.session_id in sources:
            raise ValueError(f'Select exactly one ZIP/version for session_id {src.session_id}; move the other ZIP out')
        sources[src.session_id] = src
    return sources


def plan_clips(sources, entries=()):
    if not entries:
        if len(sources) != 1:
            raise ValueError('Multiple sessions require an explicit ordered CLIPS list')
        s = next(iter(sources.values()))
        entries = [Clip(s.session_id, 0, min(s.planned_duration, s.available_end))]
    selected, prior, offset = [], {}, 0.0
    for number, entry in enumerate(entries, 1):
        clip = entry if isinstance(entry, Clip) else Clip(*entry)
        if clip.session_id not in sources:
            raise ValueError(f'Unknown session_id: {clip.session_id}')
        values = (clip.source_start_sec, clip.duration_sec)
        if any(isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) for v in values):
            raise ValueError('Clip start and duration must be finite numbers')
        start, duration = map(float, values); end = start + duration
        if start < 0 or duration <= 0:
            raise ValueError('Clip start must be nonnegative and duration positive')
        src = sources[clip.session_id]
        if end > src.available_end:
            raise ValueError(f'Clip exceeds archived coverage for {clip.session_id}')
        if any(start < b and end > a for a, b in prior.get(clip.session_id, [])):
            raise ValueError(f'Overlapping source clips for {clip.session_id}')
        prior.setdefault(clip.session_id, []).append((start, end))
        selected.append(dict(clip_id=f'clip_{number:03d}', session_id=clip.session_id,
            session_uid=src.manifest['session_uid'], source_start_sec=start, source_end_sec=end,
            duration_sec=duration, dataset_start_sec=offset, dataset_end_sec=offset + duration,
            source_origin=src.session['start_at'], boundary_before=number > 1,
            continuity_with_previous=False, includes_reporting_tail=end > src.planned_duration))
        offset += duration
    return selected


def interval_mapping(start, end, clip):
    """Retain full source interval; expose selected overlap, never scale counts."""
    a, b = max(start, clip['source_start_sec']), min(end, clip['source_end_sec'])
    if end <= start or b <= a: return None
    shift = clip['dataset_start_sec'] - clip['source_start_sec']
    return dict(source_start_sec=start, source_end_sec=end, overlap_start_sec=a, overlap_end_sec=b,
                dataset_start_sec=a + shift, dataset_end_sec=b + shift,
                truncated_start=start < a, truncated_end=end > b)


def inventory(sources, clips):
    ap, sessions, events = set(), set(), set()
    per_clip = []
    for clip in clips:
        src = sources[clip['session_id']]; counts = dict(ap_reports=0, iperf3_results=0, traffic_events=0)
        seen = set()
        for measurement in src.measurements:
            for wrapper in measurement['raw']['ap_traffic_reports']:
                raw = wrapper.get('raw') or {}; start, end = raw.get('time_start'), raw.get('time_end')
                if not start or not end: continue
                a,b = [(parse_time(t, raw.get('time_format'))-src.origin).total_seconds() for t in (start,end)]
                key = (wrapper.get('ap_id'),start,end)
                if interval_mapping(a,b,clip) and ('ap',key) not in seen:
                    seen.add(('ap',key));ap.add((src.session_id,key));counts['ap_reports']+=1
            for session in measurement['raw']['iperf3_sessions']:
                start,end=session.get('started_at'),session.get('completion_time')
                # Failed instantaneous results are events, not zero traffic.
                if not start or not end: continue
                a,b=[(parse_time(t,session.get('time_format'))-src.origin).total_seconds() for t in (start,end)]
                key=(session.get('scanner'),session.get('execution_id') or session.get('session_id'),start,end)
                overlaps=interval_mapping(a,b,clip) if b>a else clip['source_start_sec']<=a<clip['source_end_sec']
                if overlaps and ('session',key) not in seen:
                    seen.add(('session',key));sessions.add((src.session_id,key));counts['iperf3_results']+=1
        for ev in src.traffic_events:
            t=(parse_time(ev['time_local'],ev.get('time_format'))-src.origin).total_seconds()
            if clip['source_start_sec']<=t<clip['source_end_sec']:
                key=(src.session_id,ev.get('event_id'))
                if key not in seen:
                    seen.add(key);events.add(key);counts['traffic_events']+=1
        per_clip.append(dict(clip_id=clip['clip_id'],**counts))
    return dict(unique_ap_reports=len(ap),unique_iperf3_results=len(sessions),unique_traffic_events=len(events),per_clip=per_clip)


def prepare_plan(workspace, entries=(), expected_site='', expected_experiment=''):
    sources=load_sources(workspace,expected_site,expected_experiment)
    clips=plan_clips(sources,entries)
    first=next(iter(sources.values()))
    return dict(schema_version='autolab-temporal-clip-plan-v1',
        site_id=first.manifest['site_id'],experiment_id=first.manifest['experiment_id'],
        duration_sec=clips[-1]['dataset_end_sec'],clips=clips,inventory=inventory(sources,clips),
        sources=[dict(session_id=s.session_id,session_uid=s.manifest['session_uid'],filename=s.path.name,
                      sha256=s.sha256,state=s.session.get('state'),partial=bool(s.archive.get('partial')),
                      planned_duration_sec=s.planned_duration,available_end_sec=s.available_end) for s in sources.values()],
        note='Step 1 selection preview only; not an importable dataset. Spatial observations excluded.')
