"""NMS-side offline beacon normalization. No robot/network/service operations.

Edit CONFIG in __main__ and Run, or supply one input ZIP as a positional argument.
All input/output data lives under RunNMS/data/monitor_surveys.
"""
import csv
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import sys
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from tools.ap_power_normalization import BeaconCatalog, normalize_measurements, number
from tools.ap_txpower import digest, require


def json_bytes(value):
    return (json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + '\n').encode()


def normalize_archive(source, table_directory, output_directory, reference_total_dbm=20.0):
    source = Path(source)
    catalog = BeaconCatalog(table_directory)
    require(source.stat().st_size <= 512 * 1024**2, 'Input archive exceeds limit')
    source_digest = hashlib.sha256()
    with source.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            source_digest.update(block)
    source_hash = source_digest.hexdigest()
    with zipfile.ZipFile(source) as archive:
        names = archive.namelist()
        require(len(names) == len(set(names)), 'Duplicate ZIP member')
        require(all(not PurePosixPath(n).is_absolute() and '..' not in PurePosixPath(n).parts
                    and '\\' not in n and ':' not in n for n in names), 'Unsafe ZIP member')
        require(sum(i.file_size for i in archive.infolist()) <= 512 * 1024**2, 'Survey ZIP exceeds limit')
        def read(name):
            require(archive.getinfo(name).file_size <= 32 * 1024**2, 'Metadata file exceeds limit')
            return archive.read(name)
        manifest = json.loads(read('manifest.json'))
        require(manifest.get('schema') == 'ax210-monitor-survey-1', 'Unsupported manifest')
        require(manifest.get('status') == 'completed' and manifest.get('restore_ok') is True,
                'Only completed, restored monitor surveys are accepted')
        require(not manifest.get('analysis_errors'), 'Survey analysis errors need review')
        verified_files = set()
        for capture in manifest['captures']:
            require(capture.get('tuning_verified') is True and capture.get('capture_rc') == 0,
                    'Capture tuning/process was not verified')
            for info in capture['files']:
                name = info['file']
                require(name in names and name not in verified_files, 'Missing/duplicate capture file')
                require(archive.getinfo(name).file_size == info['bytes'], 'PCAP size mismatch')
                h = hashlib.sha256()
                with archive.open(name) as stream:
                    for block in iter(lambda: stream.read(1024 * 1024), b''):
                        h.update(block)
                require(h.hexdigest() == info['sha256'], 'PCAP hash mismatch')
                verified_files.add(name)
        require(verified_files, 'No captures')
        raw_measurements = read('measurements.json')
        measurements = json.loads(raw_measurements)
        require(not measurements.get('errors'), 'Measurement analysis errors need review')
        normalized = normalize_measurements(measurements, catalog, reference_total_dbm)
        require(normalized['normalization_summary']['counts'].get('normalized', 0),
                'No beacons matched a usable AP table; no output written')
        raw_frames = read('frames.csv')
        reader = csv.DictReader(io.StringIO(raw_frames.decode('utf-8')))
        extra = ['normalization_status', 'normalization_ap_id', 'source_snapshot_id',
                 'beacon_lut_id', 'reference_total_dbm', 'assumed_total_target_dbm',
                 'normalized_chain0_dbm', 'normalized_chain1_dbm', 'gain0_db', 'gain1_db']
        require(reader.fieldnames and not set(extra).intersection(reader.fieldnames), 'Input frames must be raw')
        text = io.StringIO(newline='')
        writer = csv.DictWriter(text, fieldnames=reader.fieldnames + extra)
        writer.writeheader()
        frame_counts = {}
        for row in reader:
            require(row['file'] in verified_files, 'CSV refers to an unverified capture')
            target, reason = catalog.lookup(row)
            # Raw CSV retains excluded frames. Require verified integrity again.
            if row.get('fcs_crc_matches') != 'True' or row.get('bad_fcs_flag') == 'True' or row.get('retry') == 'True':
                target, reason = None, 'excluded_raw_frame'
            row['normalization_status'] = reason or 'normalized'
            frame_counts[row['normalization_status']] = frame_counts.get(row['normalization_status'], 0) + 1
            if target:
                total = target['assumed_total_target_dbm']
                row.update(normalization_ap_id=target['ap_id'], source_snapshot_id=target['source_snapshot_id'],
                           beacon_lut_id=target['beacon_lut_id'], reference_total_dbm=reference_total_dbm,
                           assumed_total_target_dbm=total)
                for chain in (0, 1):
                    raw = number(row.get(f'chain{chain}_dbm'))
                    row[f'normalized_chain{chain}_dbm'] = raw + reference_total_dbm - total if raw is not None else ''
                    row[f'gain{chain}_db'] = raw - total if raw is not None else ''
            writer.writerow(row)
    provenance = {'schema': 'ax210-beacon-normalization-run-1', 'source_archive': source.name,
                  'source_sha256': source_hash, 'reference_total_dbm': reference_total_dbm,
                  'snapshot_ids': {ap: s['snapshot_id'] for ap, s in catalog.snapshots.items()},
                  'shared_assignments': catalog.assignments,
                  'shared_beacon_luts': catalog.profiles,
                  'frame_status_counts': frame_counts,
                  'normalization_summary': normalized['normalization_summary']}
    run_id = digest(provenance)
    provenance['run_id'] = run_id
    directory = Path(output_directory)
    directory.mkdir(parents=True, exist_ok=True)
    target_path = directory / f'{source.stem}_normalized_{run_id[:12]}.zip'
    require(source.resolve() != target_path.resolve(), 'Cannot overwrite source archive')
    fd, temporary = tempfile.mkstemp(prefix='.normalize-', suffix='.zip', dir=directory)
    os.close(fd)
    try:
        with zipfile.ZipFile(temporary, 'w', zipfile.ZIP_DEFLATED) as out:
            out.writestr('manifest.json', json_bytes(provenance))
            out.writestr('source_manifest.json', json_bytes(manifest))
            out.writestr('raw_measurements.json', raw_measurements)
            out.writestr('measurements.json', json_bytes(normalized))
            out.writestr('raw_frames.csv', raw_frames)
            out.writestr('frames.csv', text.getvalue().encode())
            for ap, snapshot in catalog.snapshots.items():
                out.writestr(f'ap_snapshots/{ap}.json', json_bytes(snapshot['document']))
        os.replace(temporary, target_path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)
    return target_path, provenance


if __name__ == '__main__':
    CONFIG = {'input_directory': ROOT / 'data/monitor_surveys/raw',
              'table_directory': ROOT / 'data/ap_txpower',
              'output_directory': ROOT / 'data/monitor_surveys/normalized',
              'reference_total_dbm': 20.0}
    try:
        require(len(sys.argv) <= 2, 'Usage: python tools/normalize_monitor_survey.py [survey.zip]')
        inputs = [Path(sys.argv[1])] if len(sys.argv) == 2 else sorted(CONFIG['input_directory'].glob('*.zip'))
        require(inputs, 'Put monitor-survey ZIPs under data/monitor_surveys/raw first')
        for source in inputs:
            path, report = normalize_archive(source, CONFIG['table_directory'], CONFIG['output_directory'],
                                             CONFIG['reference_total_dbm'])
            print(f'Written: {path}')
            print(json.dumps(report['normalization_summary']['counts'], sort_keys=True))
    except (ValueError, OSError, KeyError, TypeError, zipfile.BadZipFile) as exc:
        print(f'ERROR: {exc}', file=sys.stderr)
        raise SystemExit(1)
