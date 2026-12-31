"""Set I04C_ZIP to the original SharedOffice 22-minute DataLake source ZIP."""
from copy import deepcopy
from datetime import timedelta
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'tools'))
import temporal_ap_topology as topology
import temporal_dataset_core as core
import temporal_dataset_export as export


class InventoryTests(unittest.TestCase):
    def setUp(self):
        f = json.loads((Path(__file__).parent/'fixtures/temporal_topology_f04.json').read_text())
        start = core.archive_time(f['frame_time']).replace(second=0)
        self.source = SimpleNamespace(origin=start, session_uid='s', session_id='test', identity={})
        self.clips = [dict(clip_id='c', source_start_sec=0, source_end_sec=180,
                           dataset_start_sec=0, duration_sec=180)]
        self.records = dict(ap=dict(kind='ap', session_uid='s', data=dict(
            ap_id='AP2', reporting_ap=f['reporting_ap'], radios=f['radios'],
            windows_10s=[dict(window=0, nominal_start_utc=start.isoformat())])))
        for sec in (20, 60, 120):
            at = start + timedelta(seconds=sec)
            status = deepcopy(f['status'])
            status['last_seen'] = at.isoformat()
            if sec >= 60:
                status['associations'] = []
            clock = dict(boundary_epoch=at.timestamp(), period_sec=10, kind='status')
            self.records[str(sec)] = dict(kind='archive_ap_status', session_uid='s',
                                          data=status, provenance=[dict(forward_timing=clock)])

    def project(self):
        out = dict(topology=[], quality=[])
        topology.normalize(self.source, self.clips, deepcopy(self.records), out)
        return out['topology']

    def test_no_peer_hold_no_missing_frames_no_chaining(self):
        first, last = self.project()
        self.assertTrue(first['associations'])
        self.assertEqual(last['associations'], [])
        self.assertEqual(last['source_offset_sec'], 60)
        self.assertEqual(last['inventory_verified_status_id'], '20')
        self.assertFalse(last['traffic_report_available'])

    def test_no_seed_from_another_clip_or_session(self):
        self.clips[0]['source_start_sec'] = 60
        self.assertFalse(self.project())
        self.clips[0]['source_start_sec'] = 0
        self.records['20']['session_uid'] = 'other'
        self.assertFalse(self.project())

    def test_invalid_status(self):
        for changes in (dict(mac='other'), dict(online=False), dict(backhaul_mac='parent'),
                        dict(last_seen=self.records['20']['data']['last_seen'])):
            with self.subTest(changes=changes):
                self.records['60']['data'].update(changes)
                self.assertEqual(len(self.project()), 1)
                self.setUp()

    def test_changed_interfaces(self):
        items = self.records['60']['data']['interfaces']
        for key, value in [('bssid', 'different'), ('channel', 99), ('enabled', False),
                           ('radio', 'other'), ('channel_width_mhz', 1)]:
            with self.subTest(key=key):
                original = items[0]
                items[0] = dict(original, **{key:value})
                self.assertEqual(len(self.project()), 1)
                items[0] = original

    def test_conflicting_inventory_or_status(self):
        self.records['second'] = deepcopy(self.records['ap'])
        self.assertFalse(self.project())
        self.records['second'] = deepcopy(self.records['60'])
        self.assertEqual(len(self.project()), 1)
        del self.records['second']
        radios = self.records['ap']['data']['radios']
        radios.append(deepcopy(radios[0]))
        self.assertFalse(self.project())

    @unittest.skipUnless(os.getenv('I04C_ZIP'), 'Set I04C_ZIP for full replay')
    def test_sharedoffice(self):
        sources = core.load_sources([Path(os.environ['I04C_ZIP'])])
        d = export.build_data(sources, core.plan_clips(sources))
        rows = d['topology']
        self.assertEqual([r['dataset_offset_sec'] for r in rows], list(range(0, 1320, 10)))
        records = {r['record_id']:r for r in d['records']}
        self.assertEqual(sum(r['kind']=='ap' for r in records.values()), 21)
        for stream, count in [('observations', 1106), ('radio_observations', 1638)]:
            self.assertEqual(len(d[stream]), count)
            self.assertTrue(all(r['dataset_end_sec'] <= 1260 for r in d[stream]))
        events = [q for q in d['quality'] if q['kind']=='ap_topology_inventory_reused']
        self.assertEqual(len(events), 6)
        self.assertEqual(len({r['archive_record_id'] for r in rows[-6:]}), 6)
        for i, row in enumerate(rows[-6:]):
            self.assertEqual(row['inventory_record_id'], rows[-7]['inventory_record_id'])
            self.assertEqual(row['inventory_source'], 'prior_verified')
            self.assertEqual(row['inventory_age_sec'], 60+10*i)
            self.assertFalse(records[row['source_record_id']]['data']['traffic_report_available'])
            self.assertEqual(len(row['interfaces']), 3)
            self.assertEqual([p['interface_role'] for p in row['associations']], ['control'])
