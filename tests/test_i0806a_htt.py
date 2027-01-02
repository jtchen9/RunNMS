"""Run with python -m unittest discover -s tests -p test_i0806a_htt.py.
Set I07A_ARCHIVE to the source ZIP if it is outside D:/_Download.
"""
import contextlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'tools'))
import build_temporal_dataset as builder
from temporal_ap_v3 import _htt_fallback

NAME = 'dataset_source_DemoRoom_I07A_DemoRoom_AP1_AP4_Echo_22min_default__v000001.zip'
GROUP = dict(valid=False, reason='read_failed', counter_reset=False)
ENTRY = dict(source='htt_cca_last_records', status='ok', spans=1, duration_s=10,
             active_ms=9994, busy_ms=910, rx_ms=210)
WINDOW = dict(start='2026-12-31T11:21:00Z', end='2026-12-31T11:21:10Z',
              actual_start_utc='2026-12-31T11:21:00Z', actual_end_utc='2026-12-31T11:21:10Z')


class TestHTT(unittest.TestCase):
    def test_limits(self):
        for active in (9500, 10500):
            for busy in (0, active):
                for metric in ('active_ms', 'busy_ms'):
                    entry = dict(ENTRY, active_ms=active, busy_ms=busy)
                    result = _htt_fallback(GROUP, entry, metric, WINDOW)
                    self.assertEqual(result['quality'], 'estimated')
                    self.assertEqual(result['value'], entry[metric])
        self.assertEqual(_htt_fallback(GROUP, ENTRY, 'rx_ms', WINDOW)['quality'], 'unverified')

    def test_exclusions(self):
        for changes in (dict(valid=True), dict(counter_reset=True), dict(reason='reset')):
            self.assertIsNone(_htt_fallback(dict(GROUP, **changes), ENTRY, 'busy_ms', WINDOW))
        for changes in (dict(source='survey'), dict(status='missing'), dict(spans=2),
                        dict(spans=True), dict(duration_s=0), dict(busy_ms=-1),
                        dict(active_ms=0), dict(active_ms=None), dict(busy_ms=10000),
                        dict(busy_ms=float('nan')), dict(active_ms=9499),
                        dict(active_ms=10501), dict(duration_s=8)):
            for metric in ('active_ms', 'busy_ms'):
                result = _htt_fallback(GROUP, dict(ENTRY, **changes), metric, WINDOW)
                self.assertTrue(result is None or result['quality'] == 'unavailable', changes)
        for start in (None, 'bad', '2026-12-31T11:21:08Z', WINDOW['end']):
            result = _htt_fallback(GROUP, ENTRY, 'active_ms', dict(WINDOW, actual_start_utc=start))
            self.assertTrue(result is None or result['quality'] == 'unavailable')

    def test_i07a_export(self):
        path = Path(os.environ.get('I07A_ARCHIVE', 'D:/_Download/' + NAME))
        if not path.exists() and 'I07A_ARCHIVE' not in os.environ:
            self.skipTest('Set I07A_ARCHIVE to enable the DemoRoom replay')
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / 'temporal.zip'
            with contextlib.redirect_stdout(io.StringIO()):
                summary = builder.build_dataset([path], output)
            self.assertEqual(summary['duration_sec'], 1320)
            with zipfile.ZipFile(output) as z:
                rows = [json.loads(s) for s in z.read('radio_observations.jsonl').splitlines()]
        self.assertEqual(len(rows), 3276)
        bins = {}
        for row in rows:
            m = row['measurement']
            f = m.get('htt_fallback')
            if f:
                self.assertEqual((row['ap_id'], row['radio']), ('AP4', 'ath12k_hw2'))
                self.assertEqual(f['source'], 'htt_cca_last_records')
                self.assertIsNone(m['value'])
                self.assertEqual(m['quality'], 'unavailable')
                self.assertEqual(m['counter_group'], dict(GROUP, interval_s=None))
            if row['radio'] != 'ath12k_hw2' or row['metric'] not in ('active_ms', 'busy_ms'):
                continue
            t = row['source_start_sec']
            if f:
                self.assertEqual(f['quality'], 'partial' if t == 0 else 'estimated')
                if t:
                    self.assertEqual(f['qualification'], 'htt_active_busy_v1')
            else:
                self.assertEqual((row['ap_id'], m['source']), ('AP1', 'survey'))
            key = row['ap_id'], t, row['metric']
            self.assertNotIn(key, bins)
            bins[key] = (f or m)['value']
        self.assertEqual(len(bins), 126 * 4)

        def utilization(ap, minute):
            def total(metric):
                return sum(bins[ap, minute * 60 + offset, metric] for offset in range(0, 60, 10))
            return 100 * total('busy_ms') / total('active_ms')

        self.assertAlmostEqual(utilization('AP1', 6), 9.46, places=2)
        self.assertAlmostEqual(utilization('AP4', 6), 9.51, places=2)
        # Archive fingerprint only. Other APs may see different interference.
        errors = [abs(utilization('AP4', i) - utilization('AP1', i)) for i in range(1, 21)]
        self.assertAlmostEqual(sum(errors) / len(errors), 0.03993, places=5)
