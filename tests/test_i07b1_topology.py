"""Run with python -m unittest discover -s tests -p test_i07b1_topology.py
Set I07A_ARCHIVE to the original DataLake source ZIP for the integration tests.
"""
from pathlib import Path
from types import SimpleNamespace
import os
import sys
import tempfile
import unittest
import zipfile
import json

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'tools'))
import temporal_dataset_export as export
import temporal_ap_topology as topo


class Graph(unittest.TestCase):
    def setUp(self):
        self.nodes, self.records = {}, {}
        for ap, parent in [('A', ''), ('B', 'A'), ('C', 'B')]:
            self.records[ap] = dict(data=dict(backhaul_mac=parent.lower(),
                wireless_macs=dict(backhaul_bss={'6g': ap}, backhaul_sta={'6g': ap+'1'})))
            self.nodes[ap] = dict(archive_record_id=ap, interfaces=[dict(
                band='6g', radio=None, freq_mhz=6115, channel=33, channel_width_mhz=320)],
                upstream=dict(kind='unresolved' if parent else 'wired_gateway'))

    def test_cycle(self):
        self.records['B']['data']['backhaul_mac'] = 'c'
        errors = topo._resolve(self.nodes, self.records)
        self.assertEqual(set(errors), {'B', 'C'})
        self.assertNotIn('path_from_gateway', self.nodes['C'])

    def test_duplicate_bssid(self):
        self.records['C']['data']['wireless_macs']['backhaul_bss']['6g'] = 'A'
        self.assertEqual(set(topo._resolve(self.nodes, self.records)), {'B', 'C'})

    def test_wrong_channel(self):
        self.nodes['C']['interfaces'][0]['channel'] = 37
        self.assertEqual(set(topo._resolve(self.nodes, self.records)), {'C'})

    def test_missing_parent(self):
        del self.nodes['A']
        self.assertEqual(set(topo._resolve(self.nodes, self.records)), {'B', 'C'})

    def test_single_controller_and_conflicting_retries(self):
        origin = export.core.parse_time('2026-12-31T11:15:00Z')
        source = SimpleNamespace(session_id='s', session_uid='u', origin=origin, identity={})
        clips = [dict(clip_id='c', source_start_sec=0, source_end_sec=10,
                      dataset_start_sec=0, duration_sec=10)]
        iface = dict(self.nodes['A']['interfaces'][0], radio='hw2', bssid='a')
        status = dict(ap_id='A', mac='aa', state='active', last_seen='2026-12-31-19:15:00',
                      backhaul_mac='', interfaces=[iface], associations=[])
        prov = dict(forward_timing=dict(kind='status', period_sec=10, boundary_epoch=origin.timestamp()))
        records = dict(raw=dict(kind='archive_ap_status', session_uid='u', data=status,
                                provenance=[prov, prov]),
                       report=dict(kind='ap', session_uid='u', data=dict(ap_id='A', radios=[iface],
                           reporting_ap=dict(mac='aa', role='controller'),
                           windows_10s=[dict(window=0, nominal_start_utc=origin.isoformat())])))
        out = dict(topology=[], quality=[])
        cap = topo.normalize(source, clips, records.copy(), out)
        self.assertEqual(cap['ap_topology_normalization'], 'single_v3_controller')
        self.assertEqual(len(out['topology']), 1)
        records['other'] = dict(records['raw'], data=dict(status, mac='bb'))
        out = dict(topology=[], quality=[])
        topo.normalize(source, clips, records, out)
        self.assertFalse(out['topology'])
        self.assertEqual(out['quality'][0]['kind'], 'ap_topology_conflict')


@unittest.skipUnless(os.environ.get('I07A_ARCHIVE'), 'Set I07A_ARCHIVE for real replay')
class DemoRoom(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = Path(os.environ['I07A_ARCHIVE'])
        with zipfile.ZipFile(path) as z:
            source = export.core.read_archive(path, z)
        sources = {source.session_id: source}
        data = export.build_archive_data(sources, export.core.plan_clips(sources))
        cls.records = {x['record_id']: x for x in data['records']}
        cls.flags = [x['kind'] for x in data['quality']]
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / 'test.zip'
            export.write_package(output, data)
            with zipfile.ZipFile(output) as z:
                cls.rows = [json.loads(line) for line in z.read('topology.jsonl').splitlines()]

    def test_every_boundary(self):
        self.assertNotIn('ap_topology_conflict', self.flags)
        self.assertEqual(len(self.rows), 528)
        paths = {'AP1':['AP1'], 'AP4':['AP1','AP4'], 'AP5':['AP1','AP5'],
                 'AP6':['AP1','AP5','AP6']}
        for ap, path in paths.items():
            rows = [r for r in self.rows if r['ap_id'] == ap]
            self.assertEqual({r['dataset_offset_sec'] for r in rows}, set(range(0,1320,10)))
            for r in rows:
                self.assertEqual(r['path_from_gateway'], path)
                self.assertEqual(r['upstream'], self.records[r['source_record_id']]['data']['upstream'])
                if ap in ('AP5','AP6'):
                    self.assertIsNone(r['inventory_record_id'])
                    self.assertFalse(r['traffic_report_available'])
                    self.assertIsNone(r['upstream']['child_minute_peer_seen'])
                else:
                    self.assertEqual(r['traffic_report_available'], r['dataset_offset_sec'] < 1260)
                    self.assertEqual(self.records[r['inventory_record_id']]['data']['ap_id'], ap)

    def test_backhaul_endpoints(self):
        for r in self.rows:
            if r['ap_id'] != 'AP4':
                continue
            link = r['upstream']
            self.assertEqual(link['parent_bssid'], 'ac:91:9b:ff:f8:c0')
            self.assertEqual(link['child_sta_mac'], 'b8:82:f2:45:f4:97')
            self.assertEqual((link['freq_mhz'], link['channel_width_mhz']), (6115,320))
            for side in ('parent','child'):
                self.assertIs(link[side+'_minute_peer_seen'], True if r['traffic_report_available'] else None)
