import json
import hashlib
from pathlib import Path
import sys
import unittest
import zipfile
from test_temporal_dataset_inputs import InputTests, fixture
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'tools'))
import temporal_dataset_core as core
import temporal_dataset_export as exporter


class ExportTests(unittest.TestCase):
    setUp = InputTests.setUp
    tearDown = InputTests.tearDown
    def sources(self,spatial=False):
        fixture(self.folder,spatial=spatial)
        sources=core.load_sources(self.folder)
        src=sources['S1'];raw=src.measurements[0]['raw']['ap_traffic_reports'][0]['raw']
        raw.update(format_version=2,interval_s=60,peers=[dict(peer_mac='aa',counter_reset=True,records=[dict(category='BK',direction='ap_rx',bytes={'value':6000,'type':'measured'})])])
        if spatial:raw['location']={'x':5,'y':6};raw['rssi']=-40
        return sources
    def test_clipped_counts_preserved_and_hashes(self):
        sources=self.sources();clips=core.plan_clips(sources,[('S1',90,20)])
        path=self.folder/'out.zip';exporter.export_dataset(sources,clips,path)
        with zipfile.ZipFile(path) as z:
            manifest=json.loads(z.read('manifest.json'))
            for f in manifest['files']:
                b=z.read(f['path']);self.assertEqual(len(b),f['bytes']);self.assertEqual(hashlib.sha256(b).hexdigest(),f['sha256'])
            row=json.loads(z.read('observations.jsonl').splitlines()[0])
            self.assertEqual(row['measurements']['bytes']['value'],6000)
            self.assertEqual(row['dataset_end_sec'],20);self.assertTrue(row['truncated_start']);self.assertTrue(row['truncated_end'])
    def test_spatial_excluded(self):
        sources=self.sources(True);path=self.folder/'out.zip'
        exporter.export_dataset(sources,core.plan_clips(sources),path)
        with zipfile.ZipFile(path) as z:
            for name in z.namelist():
                text=z.read(name).decode();self.assertNotIn('"rssi":',text);self.assertNotIn('"location":',text)
            self.assertNotIn('frames.json',z.namelist())
    def test_repeat_clips_share_original_record(self):
        sources=self.sources();path=self.folder/'out.zip'
        r=exporter.export_dataset(sources,core.plan_clips(sources,[('S1',60,20),('S1',100,20)]),path)
        self.assertEqual(r['counts']['ap_reports'],1);self.assertEqual(r['counts']['observations'],2)
    def test_overwrite_rejected(self):
        sources=self.sources();path=self.folder/'out.zip';path.write_bytes(b'keep')
        with self.assertRaises(FileExistsError):exporter.export_dataset(sources,core.plan_clips(sources),path)
        self.assertEqual(path.read_bytes(),b'keep')
    def test_gaps_and_reset_flags(self):
        sources=self.sources();path=self.folder/'out.zip'
        exporter.export_dataset(sources,core.plan_clips(sources,[('S1',0,180)]),path)
        with zipfile.ZipFile(path) as z:q=json.loads(z.read('quality.json'))
        self.assertEqual(sum(x['kind']=='ap_coverage_gap' for x in q),2)
        self.assertEqual(sum(x['kind']=='peer_counter_reset' for x in q),1)
    def test_failed_result_retained(self):
        sources=self.sources();sources['S1'].measurements[0]['raw']['iperf3_sessions']=[dict(session_id='bad',scanner='A',status='error',completion_time='2026-12-05-12:01:00')]
        r=exporter.export_dataset(sources,core.plan_clips(sources),self.folder/'out.zip')
        self.assertEqual(r['counts']['iperf3_results'],1)
    def test_identity_roles(self):
        snap={'available':True,'device_identity':{'robots':{'robot':{'label':'Robot','interfaces':{'control':{'mac':'aa'},'payload':{'mac':'bb'}}}}}}
        self.assertEqual(exporter.peer_identity(snap,'AA')['interface_role'],'control')
        self.assertEqual(exporter.peer_identity(snap,'bb')['interface_role'],'payload')
        self.assertEqual(exporter.peer_identity(snap,'cc')['interface_role'],'unknown')

del InputTests
if __name__=='__main__':unittest.main()
