"""Set I07A_ARCHIVE to the original 22-minute DemoRoom ZIP, then run unittest discovery."""
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'tools'))
import temporal_ap_v3 as v3
import temporal_backhaul as bh
import temporal_dataset_export as export


class GuardTests(unittest.TestCase):
    def test_fallback_is_narrow(self):
        g = dict(valid=False, counter_reset=False, reason='read_failed')
        w = dict(source='htt_cca_last_records', status='ok', duration_s=10, spans=1,
                 active_ms=9994, busy_ms=0)
        self.assertEqual(v3._htt_fallback(g, w, 'busy_ms')['value'], 0)
        for overrides in [dict(counter_reset=True), dict(valid=True), dict(reason='unknown')]:
            self.assertIsNone(v3._htt_fallback(g | overrides, w, 'busy_ms'))
        for overrides in [dict(source='survey'), dict(spans=2), dict(status='reset'),
                          dict(active_ms=0), dict(busy_ms=9995), dict(busy_ms=None),
                          dict(duration_s=0), dict(status='missing')]:
            self.assertIsNone(v3._htt_fallback(g, w | overrides, 'busy_ms'))

    def test_no_forced_class(self):
        self.assertIsNone(bh._dominant({'VI': 4, 'BE': 4}))
        self.assertIsNone(bh._dominant({'BK': 0}))
        self.assertIsNone(bh._different({'tid': None}, {'tid': 0}, 'tid'))

    def test_ambiguous_peer_cannot_supply_traffic(self):
        node = dict(ap_id='A', source_record_id='s', traffic_report_available=True,
                    inventory_record_id='a')
        p = dict(peer_type='backhaul_ap', peer_mac='m', radio='r', freq_mhz=6115)
        for peers, expected in [([p, p], 'ambiguous_peer'), ([], 'missing_peer')]:
            result = bh._endpoint(node, 'r', 'm', 'tx', p,
                                  {'a': dict(data=dict(peers=peers))}, {})
            self.assertEqual(result['quality'], expected)
            self.assertIsNone(result['bytes'])


@unittest.skipUnless(os.environ.get('I07A_ARCHIVE'), 'Set I07A_ARCHIVE for real replay')
class BackhaulReplay(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = Path(os.environ['I07A_ARCHIVE'])
        with zipfile.ZipFile(path) as z:
            source = export.core.read_archive(path, z)
        sources = {source.session_id: source}
        data = export.build_archive_data(sources, export.core.plan_clips(sources))
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / 'replay.zip'
            export.write_package(output, data)
            with zipfile.ZipFile(output) as z:
                def read(name):
                    return [json.loads(line) for line in z.read(export.STREAMS[name]).splitlines()]
                cls.rows = {(r['ap_id'], r['source_offset_sec']): r['backhaul_directions']
                            for r in read('topology') if 'backhaul_directions' in r}
                cls.obs = read('observations')
                cls.radio = read('radio_observations')
                cls.records = {r['record_id']: r['data'] for r in read('records')}

    def test_sessions(self):
        for direction, start, tids, acs, totals in [
            ('DL', 300, (5, 1), ('VI', 'BK'), (119817443, 120562194)),
            ('UL', 840, (4, 4), ('VI', 'VI'), (119599524, 119569375)),
        ]:
            rows = [self.rows['AP4', i][direction] for i in range(start, start+180, 10)]
            for row in rows:
                self.assertEqual((row['tx']['dominant_tid'], row['rx']['dominant_tid']), tids)
                self.assertEqual((row['tx']['dominant_ac'], row['rx']['dominant_ac']), acs)
                self.assertIs(row['dominant_ac_mismatch'], direction == 'DL')
                self.assertIs(row['dominant_tid_mismatch'], direction == 'DL')
            for side, expected in zip(('tx', 'rx'), totals):
                self.assertEqual(sum(r[side]['bytes'] for r in rows), expected)

    def test_mapped_evidence(self):
        self.assertEqual((len(self.obs), len(self.radio)), (7558, 3276))
        observations = {r['observation_id']: r for r in self.obs+self.radio}
        self.assertEqual(len({d['hop_window_id'] for pair in self.rows.values()
                              for d in pair.values()}), 3*132*2)
        for i in range(0, 1260, 10):
            for direction, d in self.rows['AP4', i].items():
                self.assertEqual(d['rx']['ap_id'], 'AP4' if direction == 'DL' else 'AP1')
                for side in ('tx', 'rx'):
                    ep = d[side]
                    self.assertEqual(ep['quality'], 'partial' if i == 0 else 'valid')
                    for metric, oid in ep['observation_ids'].items():
                        obs = observations[oid]
                        self.assertEqual(obs['measurement']['value'], ep[metric])
                        self.assertEqual(obs['source_start_sec'], i)
                        self.assertEqual(obs['direction'], 'ap_'+side)
                    ppdu = ep['minute_ppdu']
                    self.assertFalse(ppdu['population_match'])
                    self.assertEqual(len(ppdu['observation_ids']), 2)
                    for oid in ppdu['observation_ids'].values():
                        self.assertEqual(observations[oid]['counting_point'],
                                         'radio_firmware' if side == 'tx' else 'htt_peer')
                rx = d['rx']
                peer = self.records[rx['report_record_id']]['peers'][rx['peer_index']]
                self.assertEqual(rx['minute_rssi']['quality'], 'complete')
                self.assertEqual(len(peer['rx_chain_rssi']['chains']), 4)

    def test_missing_endpoints(self):
        for (ap, i), pair in self.rows.items():
            for d in pair.values():
                for ep in (d['tx'], d['rx']):
                    if i >= 1260 or ep['ap_id'] in ('AP5', 'AP6'):
                        self.assertEqual(ep['quality'], 'no_report')
                        self.assertIsNone(ep['bytes'])
                        self.assertNotIn('minute_ppdu', ep)
                    elif ap == 'AP5' and i:
                        self.assertEqual(ep['quality'], 'valid')

    def test_agent_fallback(self):
        bins = {}
        for r in self.radio:
            m = r['measurement']
            if m['source'] != 'htt_cca_last_records':
                self.assertNotIn('htt_fallback', m)
                continue
            self.assertEqual(r['ap_id'], 'AP4')
            self.assertFalse(m['counter_group']['valid'])
            self.assertFalse(r['usable_for_learning'])
            self.assertIsNone(m['value'])
            candidate = m['htt_fallback']
            t = r['source_start_sec']
            self.assertEqual(candidate['quality'], 'partial' if not t else 'unverified')
            bins.setdefault(t, {})[r['metric']] = candidate['value']
        self.assertEqual(len(bins), 126)
        for b in bins.values():
            self.assertLessEqual(b['busy_ms'], b['active_ms'])
        self.assertEqual(sum(bins[i]['busy_ms'] for i in range(300,480,10)), 16827)
        self.assertEqual(sum(bins[i]['busy_ms'] for i in range(840,1020,10)), 18536)
