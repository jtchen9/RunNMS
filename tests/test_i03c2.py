"""Run with AP_SAMPLES_JSON and F04_ZIP for both complete external sources."""
from collections import defaultdict
from pathlib import Path
from types import SimpleNamespace
import json
import os
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'tools'))
import temporal_ap_v3 as ap
import temporal_dataset_core as core
import temporal_dataset_export as export
import temporal_peer_windows as windows


def project(raw):
    source = SimpleNamespace(session_id='sample', session_uid='sample',
                             identity={}, origin=ap._grid(raw)[0])
    clip = dict(source_start_sec=0, source_end_sec=60, dataset_start_sec=0, clip_id='c')
    records = {k: dict(kind='archive_ap_report', session_uid='sample',
                       data=dict(raw=raw), provenance=[]) for k in ('a', 'retry')}
    out = defaultdict(list)
    assert ap.normalize(source, [clip], records, out) == 1
    return next(r['data'] for r in records.values() if r['kind'] == 'ap')


class Windows(unittest.TestCase):
    def setUp(self):
        filename = os.getenv('AP_SAMPLES_JSON') or Path(__file__).with_name('fixtures') / 'i03c2.json'
        self.first, self.second = json.loads(Path(filename).read_text(
            encoding='utf-8-sig'))['traffic_reports']

    def test_sparse_and_residual(self):
        p = project(self.first)['peers'][0]
        rows = p['wireless_windows']
        self.assertEqual(rows[0]['rx']['by_ac'], dict(BE=49, BK=0, VI=243, VO=6))
        self.assertEqual(sum(x['tx']['tid16'] for x in rows), 1)
        self.assertEqual(sum(x['rx']['difference_to_total'] for x in rows), 2)
        self.assertEqual(sum(x['tx']['classified_packets'] for x in rows), 3611)
        self.assertEqual(sum(x['rx']['classified_packets'] for x in rows), 669)
        self.assertEqual(p['accounted_minute']['rx_packets'], 671)

    def test_reconnect(self):
        data = project(self.second)
        self.assertEqual(data['association_events'], self.second['association_events'])
        peer, other = data['peers']
        row = peer['wireless_windows'][1]
        self.assertTrue(row['transitional'])
        self.assertFalse(row['stable'])
        self.assertEqual(row['event_indices'], [0, 1])
        self.assertEqual(row['tx']['tid16'], 3)
        self.assertEqual(row['rx']['difference_to_total'], 4)
        self.assertEqual(row['accounted']['tx_bytes'], 2666)
        self.assertEqual(peer['accounted_minute'], dict(tx_bytes=3646, rx_bytes=6827,
                                                       tx_packets=35, rx_packets=73))
        self.assertTrue(all(x['stable'] for x in other['wireless_windows']))
        self.assertEqual(peer['wireless_windows'][4]['tx']['quality'], 'exact')

    def test_multiple_periods(self):
        event = dict(self.second['association_events'][0], time_utc='2026-12-30T08:49:17.000Z')
        self.second['association_events'].extend([
            event, dict(self.second['association_events'][1], time_utc='2026-12-30T08:49:18.000Z')])
        peer = project(self.second)['peers'][0]
        self.assertEqual(peer['accounted_minute']['tx_bytes'], 3646 + 1184)
        self.assertEqual(peer['wireless_windows'][1]['event_indices'], [0, 1, 2, 3])

    def test_null_gateway(self):
        self.first['gateway_stations'] = dict(windows=[
            dict(window=0, status='ok', duration_s=10, spans=1,
                 stations={'aa': None, 'bb': dict(download_bytes={'BE': 0})})])
        unknown, zero = project(self.first)['gateway_windows'][0]['stations']
        self.assertIsNone(unknown['download_bytes']['BE'])
        self.assertEqual(zero['download_bytes']['BE'], 0)

    def test_missing_tail(self):
        del self.second['association_events'][0]['since_last_reading']
        self.assertIsNone(project(self.second)['peers'][0]['accounted_minute'])

    def test_duplicate(self):
        self.second['association_events'].append(self.second['association_events'][0])
        data = project(self.second)
        self.assertEqual(data['unresolved_event_indices'], [2])
        self.assertIsNone(data['peers'][0]['accounted_minute'])

    def test_invalid_group(self):
        self.first['counter_groups']['association_events']['valid'] = False
        self.assertIsNone(project(self.first)['peers'][0]['accounted_minute'])

    def test_missing_and_inconsistent_tid(self):
        self.assertEqual(windows._tid({'tx_packets': 0}, 'tx')['quality'], 'unavailable')
        self.assertEqual(windows._tid(dict(tx_packets=1, tid_tx={'0': 2}), 'tx')['quality'],
                         'invalid')
        self.assertEqual(windows._tid(dict(tx_packets=1, tid_tx={'9': 1}), 'tx')['other_tid_packets'], 1)

    @unittest.skipUnless(os.getenv('F04_ZIP'), 'Set F04_ZIP to the original SharedOffice archive')
    def test_original_archive(self):
        sources = core.load_sources([Path(os.environ['F04_ZIP'])])
        data = export.build_archive_data(sources, core.plan_clips(sources))
        reports = [r['data'] for r in data['records'] if r['kind'] == 'ap']
        self.assertEqual([r['ap_id'] for r in reports], ['AP2'] * 10)
        self.assertEqual(len(data['observations']), 680)
        self.assertEqual(len(data['radio_observations']), 780)
        self.assertFalse(any('wireless_windows' in p for r in reports for p in r['peers']))
        self.assertTrue(any('h12_packet_audit' in row for row in data['observations']))
