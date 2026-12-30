"""I02-A. Two field subsets from F04 plus optional replay of the entire DataLake ZIP."""
from copy import deepcopy
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'tools'))
import temporal_dataset_core as core
import temporal_dataset_export as export

FIXTURE = json.loads((Path(__file__).parent / 'fixtures' / 'temporal_v3_f04.json').read_text())
MAC = '20:bd:1d:d9:4f:72'
DEVICE = 'twin-scout-foxtrot'


def project(reports, clips=()):
    manifest = dict(site_id='SharedOffice', experiment_id='F04_V3_Traffic_10min',
                    session_id='default', session_uid='default__v000001')
    identity = dict(device_identity=dict(robots={DEVICE: dict(interfaces=dict(payload=dict(mac=MAC)))}))
    archive = dict(manifest=manifest, frames=[], measurements=[dict(raw=dict(ap_traffic_reports=reports))])
    source = core.Source(None, FIXTURE['archive_sha256'],
                         dict(window=dict(start='2026-12-30T14:21:00+08:00'), duration_sec=600),
                         [], [], [], [], identity, {}, {}, [], archive)
    sources = {'default': source}
    return export.build_data(sources, core.plan_clips(sources, clips))


def rows(data, metric, direction, start, category='ALL'):
    return [r for r in data['observations'] if r['interface_role'] == 'payload'
            and r['direction'] == direction and r['category'] == category and r['metric'] == metric
            and start <= r['source_start_sec'] < start+60]


def value(row):
    return row['measurement']['value']


class V3Tests(unittest.TestCase):
    def setUp(self):
        self.reports = deepcopy(FIXTURE['ap_reports'])
        self.raw = self.reports[0]['raw']
        self.peer = self.raw['peers'][0]

    def test_reference_minutes(self):
        data = project(self.reports)
        for start, direction, total, packets in [(180, 'ap_tx', 39433956, 31250),
                                                  (420, 'ap_rx', 39406376, 31234)]:
            bins = rows(data, 'bytes', direction, start)
            self.assertEqual(len(bins), 6)
            self.assertEqual(sum(map(value, bins)), total)
            self.assertEqual(sum(map(value, rows(data, 'packets', direction, start))), packets)
            self.assertEqual(value(rows(data, 'packets', direction, start, 'BE')[0]), packets)
            self.assertTrue(all(r['device_id'] == DEVICE and r['usable_for_learning'] for r in bins))
        self.assertFalse(any(r['category'] != 'ALL' and r['metric'] == 'bytes'
                             for r in data['observations']))
        self.assertEqual(data['topology'], [])

    def test_ppdu_scope_units_and_match(self):
        data = project(self.reports)
        tx = [r for r in data['radio_observations'] if r['source_start_sec'] == 180 and 'pair_id' in r]
        rx = [rows(data, metric, 'ap_rx', 420)[0] for metric in ('rx_ppdu_count','rx_ppdu_duration')]
        for pair, expected in [(tx, [9110, 4694291]), (rx, [18319, 1768000])]:
            self.assertEqual(list(map(value, pair)), expected)
            self.assertEqual([r['measurement']['unit'] for r in pair], ['PPDU','us'])
            self.assertEqual(pair[0]['pair_id'], pair[1]['pair_id'])
            self.assertTrue(all(r['population_match'] is False for r in pair))
        self.assertNotEqual(tx[0]['pair_id'], rx[0]['pair_id'])

    def test_clip_and_actual_clock(self):
        d = project(self.reports, [('default', 185, 20)])
        first, middle, last = rows(d, 'bytes', 'ap_tx', 180)
        self.assertEqual([r['usable_for_learning'] for r in (first,middle,last)], [False,True,False])
        self.assertEqual(first['measurement_window']['actual_duration_s'], 9.993)
        self.assertEqual(first['elapsed_sec'], 10)
        self.assertEqual(first['dataset_start_sec'], 0)
        self.assertEqual(value(first), 6561138)

    def test_invalid_bins_and_zero(self):
        for entry, status in zip(self.peer['increments_10s'], ['reset','disconnected','missing','no_baseline']):
            entry['status'] = status
        self.peer['increments_10s'][4].update(spans=2, duration_s=20)
        self.peer['increments_10s'][5]['tx_bytes'] = 0
        bins = rows(project(self.reports), 'bytes', 'ap_tx', 180)
        self.assertEqual(list(map(value, bins)), [None]*5+[0])
        self.assertEqual([r['measurement']['quality'] for r in bins],
                         ['reset','missing','missing','missing','partial','valid'])
        self.assertEqual(bins[4]['measurement_window']['spans'], 2)

    def test_independent_radio_groups_and_320(self):
        radio = self.raw['radios'][0]
        radio['counter_groups']['channel_time']['counter_reset'] = True
        self.peer['htt']['counters']['rx_bw']['320'] = 9
        d = project(self.reports)
        survey = d['radio_observations'][0]
        self.assertEqual(survey['measurement']['quality'], 'reset')
        self.assertIsNone(value(survey))
        self.assertEqual(value(d['radio_observations'][24]), 9110)
        self.assertEqual(value(rows(d, 'rx_ppdu_count', 'ap_rx', 180)[0]), 30)

    def test_retry_and_conflict(self):
        duplicate = deepcopy(self.reports[0])
        data = project(self.reports+[duplicate])
        self.assertEqual(len(rows(data, 'bytes', 'ap_tx', 180)), 6)
        self.assertEqual(sum(r['kind']=='archive_ap_report' for r in data['records']), 3)
        duplicate['raw']['peers'][0]['increments_10s'][0]['tx_bytes'] += 1
        with self.assertRaisesRegex(ValueError, 'Conflicting AP v3'):
            project(self.reports+[duplicate])

    def test_departed_and_unknown(self):
        self.raw['departed_peers'] = self.raw.pop('peers')
        self.peer['peer_mac'] = '00:00:00:00:00:01'
        d = project(self.reports)
        self.assertEqual(d['observations'][0]['interface_role'], 'unknown')
        self.assertIsNone(d['observations'][0]['device_id'])
        self.assertTrue(d['observations'][0]['source_path'].startswith('departed_peers/'))

    def test_gateway_separate(self):
        self.raw['gateway_stations'] = dict(windows=[dict(window=0, duration_s=10, spans=1,
            status='ok', stations={MAC: dict(download_bytes=dict(BE=0, BK=100, VO=None))})])
        d = project(self.reports)
        ap = next(r['data'] for r in d['records'] if r['kind']=='ap')
        self.assertEqual(ap['gateway_windows'][0]['stations'][0]['download_bytes'],
                         dict(BE=0, BK=100, VO=None, VI=None))
        self.assertEqual(ap['gateway_windows'][1]['stations'], [])
        self.assertEqual(sum(map(value, rows(d, 'bytes', 'ap_tx', 180))), 39433956)

    def test_partial_startup(self):
        self.raw['complete'] = False
        self.raw['windows_10s'] = self.raw['windows_10s'][2:]
        self.raw['windows_10s'][0]['start_utc'] = '2026-12-30T06:24:26.979Z'
        self.raw['time_start_utc'] = self.raw['windows_10s'][0]['start_utc']
        d = project(self.reports)
        bins = rows(d, 'bytes', 'ap_tx', 180)
        self.assertEqual(len(bins), 4)
        self.assertIsNone(value(bins[0]))
        self.assertTrue(bins[1]['usable_for_learning'])
        self.assertIsNone(value(rows(d, 'rx_ppdu_count', 'ap_rx', 180)[0]))

    def test_missing_read_and_null(self):
        self.raw['windows_10s'][1]['end_utc'] = None
        self.peer['increments_10s'][2]['tx_bytes'] = None
        bins = rows(project(self.reports), 'bytes', 'ap_tx', 180)
        self.assertEqual([r['measurement']['quality'] for r in bins[1:3]], ['missing','unavailable'])
        self.assertEqual(list(map(value, bins[1:3])), [None, None])

    def test_legacy_preserved(self):
        self.raw['format_version'] = 2
        d = project(self.reports[:1])
        self.assertFalse(d['observations'] or d['radio_observations'])
        self.assertEqual(d['records'][0]['data'], self.reports[0])

    @unittest.skipUnless(os.getenv('F04_ZIP'), 'Set F04_ZIP to replay the full SharedOffice archive')
    def test_full_archive(self):
        sources = core.load_sources([Path(os.environ['F04_ZIP'])])
        source, = sources.values()
        self.assertEqual(source.sha256, FIXTURE['archive_sha256'])
        d = export.build_data(sources, core.plan_clips(sources))
        self.assertEqual(d['dataset']['duration_sec'], 600)
        self.assertEqual(sum(r['kind']=='archive_ap_report' for r in d['records']), 12)
        self.assertEqual(d['capabilities'][0]['normalized_ap_minutes'], 10)
        self.assertEqual(len(d['observations']), 680)
        self.assertEqual(len(d['radio_observations']), 780)
        self.assertEqual(set(r['interface_role'] for r in d['observations']), {'payload','control'})
        self.assertEqual(list(map(value, rows(d, 'bytes', 'ap_tx', 0)))[:2], [None,None])
        self.assertEqual(sum(map(value, rows(d, 'bytes', 'ap_tx', 180))), 39433956)
        self.assertEqual(sum(map(value, rows(d, 'bytes', 'ap_rx', 420))), 39406376)
        self.assertEqual(len({r['observation_id'] for r in d['observations']+d['radio_observations']}), 1460)
        with tempfile.TemporaryDirectory() as tmp:
            a, b = Path(tmp)/'a.zip', Path(tmp)/'b.zip'
            export.write_package(a, d)
            export.export_dataset(sources, core.plan_clips(sources), b)
            self.assertEqual(a.read_bytes(), b.read_bytes())
            with zipfile.ZipFile(a) as z:
                self.assertEqual(len(z.read('observations.jsonl').splitlines()), 680)


if __name__ == '__main__':
    unittest.main()
