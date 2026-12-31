"""I04-A. Archived field excerpts always run. Full archives replay independently."""
from copy import deepcopy
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'tools'))
import build_spatial_signature_dataset as spatial
import temporal_ap_v3 as ap
import temporal_dataset_core as core
import temporal_dataset_export as export

FIXTURE = json.loads((Path(__file__).parent/'fixtures'/'i04a_sharedoffice.json').read_text())
FIELD = 'rx_per_chain_rssi_in_dbm'


class HTTTests(unittest.TestCase):
    def setUp(self):
        self.htt = deepcopy(FIXTURE['htt'])

    def project(self):
        return ap._rx_chains(self.htt, range(6))

    def test_f04_1429(self):
        result = self.project()
        self.assertEqual(result['column'], 0)
        self.assertEqual(result['quality'], 'complete')
        self.assertEqual([c['mean_dbm'] for c in result['chains']], [-53.5,-57.3,-58.2,-56.3])
        self.assertEqual([c['valid_samples'] for c in result['chains']], [6]*4)
        self.assertEqual([x['frame_type'] for x in result['fresh_readings']], ['0x88']*6)
        self.assertEqual(self.htt, FIXTURE['htt'])

    def test_partial_and_padding(self):
        self.htt[FIELD+'_mean'][1][0] = -128
        self.htt[FIELD+'_valid_samples'][2][0] = 0
        result = self.project()
        self.assertEqual(result['quality'], 'partial')
        self.assertEqual([c['chain_index'] for c in result['chains']], list(range(4)))
        self.assertEqual([c['valid_samples'] for c in result['chains']], [6,0,0,6])
        self.assertEqual([c['mean_dbm'] for c in result['chains']], [-53.5,None,None,-56.3])

    def test_linear_mean_excludes_failed_stale_and_sentinels(self):
        samples = self.htt['readings']
        samples[0]['fresh'] = False
        samples[1]['read_ok'] = False
        for sample, value in zip(samples[2:], [0,-128,-40,-60]):
            sample[FIELD][0][0] = value
        self.htt[FIELD+'_valid_samples'][0][0] = 2
        self.htt[FIELD+'_mean'][0][0] = -43.0
        self.assertEqual(self.project()['chains'][0]['mean_dbm'], -43.0)
        self.htt[FIELD+'_mean'][0][0] = -50
        self.assertEqual(self.project()['chains'][0]['reason'], 'linear_mean_mismatch')

    def test_no_segment_substitution(self):
        self.htt[FIELD+'_ext_mean'] = deepcopy(self.htt[FIELD+'_mean'])
        self.htt[FIELD+'_mean'] = [[], [0], None]
        self.assertEqual(self.project()['quality'], 'unavailable')
        self.assertEqual(ap._rx_chains({}, range(6))['quality'], 'unavailable')

    def test_duplicate_fresh_window(self):
        self.htt['readings'].append(self.htt['readings'][0])
        self.assertEqual(self.project()['quality'], 'unavailable')

    @unittest.skipUnless(os.getenv('F04_ZIP'), 'Set F04_ZIP for the 10-minute archive')
    def test_full_f04(self):
        sources = core.load_sources([Path(os.environ['F04_ZIP'])])
        source, = sources.values()
        self.assertEqual(source.sha256,FIXTURE['temporal_sha256'])
        data = export.build_data(sources,core.plan_clips(sources))
        records = {r['record_id']:r for r in data['records']}
        vectors = {}
        for rec in records.values():
            if rec['kind'] != 'ap':
                continue
            report = rec['data']
            raw = records[report['archive_record_ids'][0]]['data']['raw']
            for peer in report['peers']:
                if peer['interface_role'] != 'payload':
                    self.assertNotIn('rx_chain_rssi',peer)
                    continue
                self.assertEqual(peer['htt'], next(p['htt'] for p in raw['peers']
                                                   if p['peer_mac']==peer['peer_mac']))
                result = peer['rx_chain_rssi']
                self.assertEqual(result['timing_convention'], 'start')
                self.assertFalse(any(t['aligned'] for t in result['reading_timing']))
                if raw['time_end'].endswith('14:22:00'):
                    self.assertEqual(result['association_scope'], 'reset')
                    self.assertEqual(result['chains'], [])
                else:
                    self.assertEqual(result['quality'], 'complete')
                vectors[raw['time_end'][-8:]] = peer['rx_chain_rssi']['chains']
        self.assertEqual(len(vectors),10)
        self.assertEqual([c['valid_samples'] for c in vectors['14:25:00']], [4]*4)
        self.assertEqual([c['mean_dbm'] for c in vectors['14:29:00']], [-53.5,-57.3,-58.2,-56.3])


class ControllerTests(unittest.TestCase):
    """Run C2 then I04-A with test-only payload identities for Joanna's two STAs."""
    def setUp(self):
        path = os.getenv('AP_SAMPLES_JSON') or Path(__file__).parent/'fixtures'/'i04a_controller.json'
        self.first, self.second = json.loads(Path(path).read_text(encoding='utf-8-sig'))['traffic_reports']

    def project(self, raw):
        from collections import defaultdict
        from types import SimpleNamespace
        robots = {str(i): dict(interfaces=dict(payload=dict(mac=p['peer_mac'])))
                  for i, p in enumerate(raw['peers'])}
        source = SimpleNamespace(session_uid='sample', session_id='sample', origin=ap._grid(raw)[0],
                                 identity=dict(device_identity=dict(robots=robots)))
        records = {'raw': dict(kind='archive_ap_report', data=dict(raw=raw), provenance=[],
                               session_uid='sample')}
        clip = dict(source_start_sec=0, source_end_sec=60, dataset_start_sec=0, clip_id='test')
        before = deepcopy(raw)
        self.assertEqual(ap.normalize(source, [clip], records, defaultdict(list)), 1)
        self.assertEqual(raw, before)
        return next(r['data']['peers'] for r in records.values() if r['kind']=='ap')

    def test_end_alignment(self):
        for raw in (self.first, self.second):
            for peer in self.project(raw):
                r = peer['rx_chain_rssi']
                self.assertEqual(r['timing_convention'], 'end')
                self.assertEqual(len(r['reading_timing']), 6)
                for t in r['reading_timing']:
                    self.assertIs(t['rx_packets_match'], True)
                    self.assertLessEqual(abs(t['offset_s']), 1)
                self.assertEqual(r['reading_timing'][-1]['window'], 5)
        first = self.project(self.first)[0]['rx_chain_rssi']
        self.assertTrue(all(t['aligned'] for t in first['reading_timing']))
        self.assertEqual([c['mean_dbm'] for c in first['chains']], [-53.1,-46.6,-52.9,-49.3])

    def test_reconnect(self):
        peer, other = self.project(self.second)
        r = peer['rx_chain_rssi']
        self.assertEqual(r['association_scope'], 'transition')
        self.assertEqual(r['event_indices'], [0,1])
        self.assertEqual(r['chains'], [])
        self.assertEqual(r['quality'], 'unavailable')
        self.assertEqual(len(r['fresh_readings']), 5)
        self.assertFalse(r['reading_timing'][1]['aligned'])
        self.assertFalse(r['reading_timing'][4]['aligned'])
        self.assertEqual(peer['htt'], self.second['peers'][0]['htt'])
        self.assertEqual(peer['accounted_minute']['tx_bytes'], 3646)
        self.assertEqual(other['rx_chain_rssi']['quality'], 'complete')
        self.assertEqual(other['rx_chain_rssi']['association_scope'], 'stable')

    def test_invalid_event_group(self):
        self.first['counter_groups']['association_events']['valid'] = False
        r = self.project(self.first)[0]['rx_chain_rssi']
        self.assertEqual(r['association_scope'], 'unknown')
        self.assertFalse(r['chains'])

    def test_mismatch(self):
        self.first['peers'][0]['htt']['readings'][0]['rx_packets_since_previous'] += 1
        r = self.project(self.first)[0]['rx_chain_rssi']
        self.assertFalse(r['reading_timing'][0]['aligned'])
        self.assertTrue(r['reading_timing'][1]['aligned'])

    def test_ambiguous_timing(self):
        for stamp in (None, 'bad', self.first['windows_10s'][0]['nominal_start_utc']):
            self.first['peers'][0]['htt']['readings'][0]['time_utc'] = stamp
            r = self.project(self.first)[0]['rx_chain_rssi']
            self.assertEqual(r['timing_convention'], 'mixed')
            self.assertFalse(any(t['aligned'] for t in r['reading_timing']))


class AX210Tests(unittest.TestCase):
    def test_archived_entry(self):
        slot = spatial.derive_slot([({}, FIXTURE['monitor'])])
        self.assertEqual(slot['valid_samples'],[29,29])
        self.assertEqual(slot['rx_chain_quality'],'complete')
        self.assertAlmostEqual(slot['raw_rssi_dbm'][0], -38.593133851769124)
        self.assertAlmostEqual(slot['raw_rssi_dbm'][1], -37.847602161873205)

    def test_one_good_chain(self):
        for r,n in [(0,4),(-128,4),(-44,0),(-44,True),(-44,1.5),(None,4),(2,1)]:
            entry = dict(FIXTURE['monitor'],RSSI_0=r,samples_0=n,paired_samples=0)
            slot = spatial.derive_slot([({},entry)])
            self.assertEqual(slot['rx_chain_quality'],'partial')
            self.assertEqual(slot['valid_samples'],[0,29])
            self.assertIsNone(slot['raw_rssi_dbm'][0])
            self.assertEqual(slot['raw_rssi_dbm'][1],entry['RSSI_1'])
            self.assertEqual(spatial._validate_ax210(entry)['rejected_ax210_chains']['RSSI_0'],
                             dict(value=r,samples=n))
            self.assertEqual(entry['RSSI_0'],r)

    def test_no_valid_chain_or_ambiguous(self):
        entry = dict(FIXTURE['monitor'],RSSI_0=0,RSSI_1=-128)
        slot = spatial.derive_slot([({},entry)])
        self.assertEqual(slot['state'],'unavailable')
        self.assertIsNone(slot['gain_db'])
        self.assertEqual(spatial.derive_slot([({},entry)]*2)['state'],'ambiguous')

    @unittest.skipUnless(os.getenv('AX210_ZIP'), 'Set AX210_ZIP for historical scan archive')
    def test_full_scan(self):
        from unittest.mock import patch
        path = Path(os.environ['AX210_ZIP'])
        source = spatial.read_source(path)
        self.assertEqual(source[3], FIXTURE['spatial_sha256'])
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp)/'scans.zip'
            spatial.build_dataset([path],target,ap_ids=['AP2'],layout_revision='validation-only')
            with zipfile.ZipFile(target) as z:
                scans = [json.loads(line) for line in z.read('observations.jsonl').splitlines()]
            self.assertEqual(len(scans),7)
            self.assertTrue(all(s['payload_mac_verified'] for s in scans))
            slots = [v for s in scans for v in s['slots'] if v['frequency_mhz']==5180]
            self.assertEqual(len(slots),7)
            self.assertTrue(all(v['rx_chain_quality']=='complete' for v in slots))
            robots = source[1]['device_identity_snapshot']['device_identity']['robots']
            robots['twin-scout-foxtrot']['interfaces']['payload']['mac'] = '00:11:22:33:44:55'
            with patch.object(spatial,'read_source',return_value=source), self.assertRaisesRegex(
                    ValueError,'payload MAC'):
                spatial.build_dataset([path],Path(tmp)/'bad.zip',ap_ids=['AP2'],layout_revision='test')


if __name__ == '__main__':
    unittest.main()
