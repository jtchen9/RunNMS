"""H12 evidence contract. Reuse the SharedOffice F04 excerpts and optional original ZIP."""
import os
from pathlib import Path
import unittest

from test_temporal_ap_v3 import FIXTURE, core, export, project, rows
from copy import deepcopy


class EvidenceTests(unittest.TestCase):
    def test_scope_and_no_fabricated_measurements(self):
        d = project(FIXTURE['ap_reports'])
        for stream, scope in [('observations','peer_rx'), ('radio_observations','radio_tx')]:
            pairs = [r for r in d[stream] if 'pair_id' in r]
            self.assertEqual(len(pairs), 4)
            self.assertTrue(all(r['h12_candidate'] == scope and r['population_match'] is False
                                for r in pairs))
        for offset, side, n in [(180,'ap_tx',31250), (420,'ap_rx',31234)]:
            row, = rows(d, 'packets', side, offset, 'BE')
            self.assertTrue(row['h12_packet_audit']['eligible'])
            self.assertEqual(row['h12_packet_audit']['tid_total'], n)
        self.assertFalse(any(r['category'] != 'ALL' and r['metric']=='bytes' for r in d['observations']))

    def test_missing_and_unclassified(self):
        for change in ({'difference_to_total': 1}, {'by_tid': {'16': 31250}},
                       {'by_tid': None}, {'by_ac': {'BE': 31250}}):
            reports = deepcopy(FIXTURE['ap_reports'])
            reports[0]['raw']['peers'][0]['tid_packets']['tx'].update(change)
            row, = rows(project(reports), 'packets', 'ap_tx', 180, 'BE')
            self.assertFalse(row['h12_packet_audit']['eligible'])
            self.assertEqual(row['measurement']['value'], 31250)

    def test_reset_and_clip_never_nominated(self):
        reports = deepcopy(FIXTURE['ap_reports'])
        reports[0]['raw']['peers'][0]['htt']['counters']['counter_reset'] = True
        d = project(reports)
        self.assertNotIn('h12_candidate', rows(d,'rx_ppdu_duration','ap_rx',180)[0])
        clipped = project(reports, [('default',185,20)])
        for stream in ('observations','radio_observations'):
            self.assertFalse(any('h12_candidate' in r for r in clipped[stream]))

    @unittest.skipUnless(os.getenv('F04_ZIP'), 'Full DataLake replay requires F04_ZIP')
    def test_real_mismatches_at_1427(self):
        sources = core.load_sources([Path(os.environ['F04_ZIP'])])
        d = export.build_data(sources, core.plan_clips(sources))
        for side, diff in [('ap_tx',0), ('ap_rx',2)]:
            row, = rows(d,'packets',side,300,'BE')
            audit = row['h12_packet_audit']
            self.assertEqual(audit['difference_to_total'], diff)
            self.assertEqual(audit['reason'], 'unreconciled_tid')
        self.assertEqual(len(d['topology']),60)


if __name__ == '__main__':
    unittest.main()
