"""F04 AP2 status subset at 14:24:20 and optional complete real archive replay."""
from copy import deepcopy
import json
import os
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'tools'))
import temporal_dataset_core as core
import temporal_dataset_export as export

FIXTURES = Path(__file__).parent / 'fixtures'
FRAME = json.loads((FIXTURES/'temporal_topology_f04.json').read_text())
V3 = json.loads((FIXTURES/'temporal_v3_f04.json').read_text())
DEVICE = 'twin-scout-foxtrot'


class TopologyTests(unittest.TestCase):
    def setUp(self):
        self.status = deepcopy(FRAME['status'])
        self.clock = deepcopy(FRAME['forward_timing'])
        self.frame = dict(time_local=FRAME['frame_time'], snapshot=dict(
            aps=[self.status], forward_timing=self.clock))
        self.report = deepcopy(V3['ap_reports'][0])
        self.raw = self.report['raw']
        self.raw['reporting_ap'] = deepcopy(FRAME['reporting_ap'])
        self.raw['radios'] = deepcopy(FRAME['radios'])
        self.robots = {DEVICE: deepcopy(FRAME['robot'])}
        self.archive = dict(manifest=dict(site_id='SharedOffice', experiment_id='F04_V3_Traffic_10min',
                            session_id='default', session_uid='default__v000001'), frames=[self.frame],
                            measurements=[dict(raw=dict(ap_traffic_reports=[self.report]))])

    def project(self, offset=200, duration=10):
        source = core.Source(None, FRAME['archive_sha256'],
                             dict(window=dict(start='2026-12-30T14:21:00+08:00'), duration_sec=600),
                             [], [], [], [], dict(device_identity=dict(robots=self.robots)), {}, {}, [],
                             self.archive)
        sources = {'default': source}
        return export.build_data(sources, core.plan_clips(sources, [('default', offset, duration)]))

    def test_bindings_and_provenance(self):
        d = self.project()
        row, = d['topology']
        self.assertEqual(row['source_offset_sec'], 200)
        self.assertEqual(row['dataset_offset_sec'], 0)
        self.assertEqual(row['upstream']['kind'], 'wired_gateway')
        self.assertEqual({v['ifname']:v['radio'] for v in row['interfaces']},
                         {'wlan0.2':'ath12k_hw2','wlan1.2':'ath12k_hw1','wlan2.2':'ath12k_hw0'})
        self.assertEqual({p['interface_role'] for p in row['associations']}, {'payload','control'})
        for peer in row['associations']:
            self.assertEqual(peer['device_id'], DEVICE)
            self.assertEqual(peer['bssid'], 'ae:91:9b:ff:fa:d0')
            self.assertEqual(peer['radio'], 'ath12k_hw1')
        by_id = {r['record_id']: r for r in d['records']}
        for k, kind in [('source_record_id','status'), ('archive_record_id','archive_ap_status'),
                        ('inventory_record_id','ap')]:
            self.assertEqual(by_id[row[k]]['kind'], kind)
        self.assertEqual(by_id[row['archive_record_id']]['data'], self.status)

    def test_no_inferred_hold_or_wrapup(self):
        next_frame = deepcopy(self.frame)
        next_frame['snapshot']['forward_timing']['boundary_epoch'] += 20
        self.archive['frames'].append(next_frame)
        d = self.project(duration=30)
        self.assertEqual([r['dataset_offset_sec'] for r in d['topology']], [0,20])
        self.assertTrue(d['topology'][1]['repeated_last_seen'])
        self.assertIn('ap_topology_incomplete', {q['kind'] for q in d['quality']})
        self.assertEqual(len(self.project(duration=20)['topology']), 1)

    def test_missing_or_ambiguous_inventory(self):
        self.raw['radios'].append(dict(self.raw['radios'][1],radio='other'))
        self.assertFalse(self.project()['topology'])
        self.raw['radios'].pop()
        self.status['interfaces'][0]['channel'] = 99
        self.assertFalse(self.project()['topology'])

    def test_unknown_station_is_not_a_robot(self):
        self.robots.clear()
        d = self.project()
        self.assertTrue(all(p['interface_role']=='unknown' and p['device_id'] is None
                            for p in d['topology'][0]['associations']))
        self.assertIn('ap_unknown_station', {q['kind'] for q in d['quality']})

    def test_missing_associations_distinct_from_empty(self):
        self.status['associations'] = []
        self.assertEqual(self.project()['topology'][0]['associations'], [])
        del self.status['associations']
        self.assertFalse(self.project()['topology'])

    def test_ambiguous_ssid(self):
        self.status['interfaces'].append(dict(self.status['interfaces'][1], bssid='00:11:22:33:44:55'))
        self.assertFalse(self.project()['topology'])
        for peer in self.status['associations']:
            peer['bssid'] = self.status['interfaces'][1]['bssid']
        self.assertEqual(len(self.project()['topology']), 1)

    def test_retries_and_conflicts(self):
        second = deepcopy(self.frame)
        self.archive['frames'].append(second)
        self.assertEqual(len(self.project()['topology']), 1)
        second['snapshot']['aps'][0]['associations'] = []
        self.assertFalse(self.project()['topology'])

    def test_invalid_status(self):
        for field, value in [('state','stale'), ('online', False), ('backhaul_mac','parent'),
                             ('mac','00:11:22:33:44:55')]:
            with self.subTest(field=field):
                previous = self.status[field]
                self.status[field] = value
                self.assertFalse(self.project()['topology'])
                self.status[field] = previous
        self.raw['reporting_ap']['role'] = 'agent'
        self.assertFalse(self.project()['topology'])

    def test_mesh_not_reduced_to_controller(self):
        agent = deepcopy(self.report)
        agent['ap_id'] = agent['raw']['device_name'] = 'AP4'
        agent['raw']['reporting_ap']['role'] = 'agent'
        self.archive['measurements'][0]['raw']['ap_traffic_reports'].append(agent)
        d = self.project()
        self.assertFalse(d['topology'])
        self.assertIn('ap_topology_unresolved', {q['kind'] for q in d['quality']})

    def test_missing_or_unaligned_clock(self):
        self.clock['boundary_epoch'] += 1
        self.assertFalse(self.project()['topology'])
        del self.clock['boundary_epoch']
        self.assertFalse(self.project()['topology'])

    @unittest.skipUnless(os.getenv('F04_ZIP'), 'Set F04_ZIP for full SharedOffice replay')
    def test_full_archive(self):
        sources = core.load_sources([Path(os.environ['F04_ZIP'])])
        source, = sources.values()
        self.assertEqual(source.sha256, FRAME['archive_sha256'])
        d = export.build_data(sources, core.plan_clips(sources))
        rows = d['topology']
        self.assertEqual([r['source_offset_sec'] for r in rows], list(range(0,600,10)))
        self.assertEqual({r['ap_id'] for r in rows}, {'AP2'})
        self.assertEqual([r['source_offset_sec'] for r in rows if r['repeated_last_seen']], [400])
        self.assertEqual(len({r['topology_id'] for r in rows}), 60)
        self.assertEqual([len(r['interfaces']) for r in rows], [3]*60)
        for role, begin in [('payload',20), ('control',0)]:
            self.assertEqual([r['source_offset_sec'] for r in rows for p in r['associations']
                              if p['device_id']==DEVICE and p['interface_role']==role],
                             list(range(begin,600,10)))
        self.assertEqual((len(d['observations']),len(d['radio_observations'])), (680,780))
        self.assertEqual(d['capabilities'][0]['repeated_last_seen'], 1)


if __name__ == '__main__':
    unittest.main()
