"""Set I07A_ARCHIVE and I04C_ARCHIVE to the original DataLake source ZIPs.
Run python -m unittest discover -s tests -p "test_i07b*.py" -v
"""
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'tools'))
import temporal_dataset_export as export


def source(name):
    path = Path(os.environ[name])
    with zipfile.ZipFile(path) as archive:
        return export.core.read_archive(path, archive)


def reopen(case, src):
    sources = {src.session_id: src}
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / 'temporal.zip'
        result = export.export_dataset(sources, export.core.plan_clips(sources), path)
        with zipfile.ZipFile(path) as package:
            manifest = json.loads(package.read('manifest.json'))
            case.assertEqual(manifest['schema_version'], 'autolab-temporal-dataset-v2')
            case.assertEqual({x['path'] for x in manifest['files']}, set(package.namelist())-{'manifest.json'})
            for entry in manifest['files']:
                content = package.read(entry['path'])
                case.assertEqual(len(content), entry['bytes'])
                case.assertEqual(hashlib.sha256(content).hexdigest(), entry['sha256'])
            dataset = json.loads(package.read('dataset.json'))
            case.assertEqual(dataset['duration_sec'], 1320)
            case.assertEqual(dataset['counts'], result['counts'])
            cap, = json.loads(package.read('capabilities.json'))
            def rows(key):
                return [json.loads(line) for line in package.read(export.STREAMS[key]).splitlines()]
            return cap, dataset, rows('topology'), rows('radio_observations')


@unittest.skipUnless(os.getenv('I04C_ARCHIVE'), 'Set I04C_ARCHIVE')
class SingleAP(unittest.TestCase):
    def test_shared_office(self):
        cap, dataset, rows, radio = reopen(self, source('I04C_ARCHIVE'))
        self.assertEqual(cap['ap_topology_normalization'], 'single_v3_controller')
        self.assertNotIn('backhaul', cap)
        self.assertNotIn('backhaul_direction_views', cap)
        self.assertEqual((len(rows), len(radio), dataset['counts']['observations']), (132,1638,1106))
        self.assertTrue(all(r['ap_id'] == 'AP2' and 'backhaul_directions' not in r for r in rows))
        tail = [r for r in rows if r['source_offset_sec'] >= 1260]
        self.assertEqual(len(tail), 6)
        for r in tail:
            self.assertEqual(r['inventory_source'], 'prior_verified')
            self.assertFalse(r['traffic_report_available'])


@unittest.skipUnless(os.getenv('I07A_ARCHIVE'), 'Set I07A_ARCHIVE')
class Mesh(unittest.TestCase):
    def test_demo_room(self):
        cap, dataset, rows, radio = reopen(self, source('I07A_ARCHIVE'))
        self.assertEqual(cap['backhaul_direction_views'], 792)
        self.assertEqual((len(rows), len(radio), dataset['counts']['observations']), (528,3276,7558))
        self.assertNotIn('directional backhaul accounting', dataset['unsupported'])
        summaries = cap['backhaul']['counter_windows']
        self.assertEqual(len(summaries), 6)
        for s in summaries:
            key = s['child_ap']
            self.assertEqual(s['both'], 125 if key == 'AP4' else 0)
            self.assertEqual(s['tx_only'], 125 if key == 'AP5' and s['direction']=='DL' else 0)
            self.assertEqual(s['rx_only'], 125 if key == 'AP5' and s['direction']=='UL' else 0)
            self.assertEqual(s['no_report'], 132 if key == 'AP6' else 6)
            self.assertEqual(s['partial'], 0 if key == 'AP6' else 1)
        by_id = {r['observation_id']: r for r in radio}
        for row in rows:
            for d in row.get('backhaul_directions', {}).values():
                for ep in (d['tx'], d['rx']):
                    refs = ep['channel_time_ids']
                    if ep['quality'] == 'no_report':
                        self.assertFalse(refs)
                        continue
                    self.assertEqual(set(refs), {'active_ms','busy_ms','rx_ms','tx_ms'})
                    for metric, oid in refs.items():
                        obs = by_id[oid]
                        self.assertEqual(obs['metric'], metric)
                        self.assertEqual(obs['source_start_sec'], row['source_offset_sec'])
                        self.assertEqual(obs['source_record_id'], ep['report_record_id'])
                        self.assertEqual(obs['radio'], ep['radio'])
                        self.assertEqual('htt_fallback' in obs['measurement'], ep['ap_id']=='AP4')

    def test_disjoint_clips_and_cross_clip_reference(self):
        src = source('I07A_ARCHIVE')
        sources = {src.session_id: src}
        clips = export.core.plan_clips(sources, [(src.session_id,300,25),(src.session_id,840,20)])
        data = export.build_data(sources, clips)
        rows = [r for r in data['topology'] if r['ap_id']=='AP4']
        self.assertEqual([r['dataset_offset_sec'] for r in rows], [0,10,20,25,35])
        self.assertEqual(rows[2]['backhaul_directions']['DL']['counter_coverage'], 'partial')
        first, last = [r['backhaul_directions']['DL']['tx'] for r in (rows[0],rows[-1])]
        first['observation_ids']['bytes'] = last['observation_ids']['bytes']
        with self.assertRaisesRegex(ValueError, 'Broken backhaul observation'):
            export.temporal_backhaul.integrate(src, {r['record_id']:r for r in data['records']},
                                               data, data['capabilities'][0]['backhaul_direction_views'])
