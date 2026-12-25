"""Synchronized temporal source loading and ordered clips (standard library).

Only the explicit fixture-ap-contract-v0 mapper is available until AP feasibility
is confirmed. This is not a parser for an imaginary released firmware version.
"""
from dataclasses import dataclass
from datetime import datetime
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

    @property
    def origin(self):
        return parse_time(self.meta['window']['start'])

    @property
    def session_id(self):
        return self.reports[0]['session_id']

    @property
    def session_uid(self):
        return self.session_id  # fixture session identity; version pinned separately by ZIP digest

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
        pair = tuple(s.reports[0][k] for k in ('site_id','experiment_id'))
        identity = identity or pair
        require(pair == identity, 'Only sessions of the same site and experiment may be merged')
        require(s.session_id not in sources, 'Select only one ZIP/version per session')
        sources[s.session_id] = s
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
