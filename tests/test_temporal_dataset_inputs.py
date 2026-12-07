import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'tools'))
import temporal_dataset_core as core


def fixture(folder, name='one', session='S1', version='v1', experiment='trial', spatial=False, corrupt=False):
    identity=dict(site_id='DemoRoom',experiment_id=experiment,session_id=session,session_uid=version)
    meta=dict(identity,registration_uid='r',start_at='2026-12-05-12:00:00',end_at='2026-12-05-13:00:00')
    archive=dict(identity,to_time='2026-12-05-13:02:00')
    ap={'ap_id':'AP3','raw':{'time_start':'2026-12-05-12:01:00','time_end':'2026-12-05-12:02:00','peers':[]}}
    raw=dict(ap_traffic_reports=[ap],iperf3_sessions=[])
    if spatial: raw.update(items=[{'rssi':-50,'location':{'x':1,'y':2}}],measurement_summary={'scan_by_robot':[{'scanner':'A'}]})
    measurements=[dict(identity,measurement_id='m1',time_local='2026-12-05-12:02:00',raw=raw)]
    frames=[{'snapshot':{'robots':[{'location':{'x':1},'rssi':-50}]}}] if spatial else []
    files={'CommandSheet.csv':b'scanner,t_offset_sec,category,action,args_json\n','preparation_events.jsonl':b''}
    for n,x in [('registration_meta',meta),('session_meta',meta),('archive_meta',archive),('summary',identity),('frames',frames),('events',[]),('measurements',measurements)]:files[n+'.json']=json.dumps(x).encode()
    manifest=dict(identity,schema_version=core.SOURCE_SCHEMA,registration_uid='r',archive_snapshot=archive,
                  command_csv_path='CommandSheet.csv',command_csv_sha256=hashlib.sha256(files['CommandSheet.csv']).hexdigest(),
                  counts={'frames':len(frames),'events':0,'measurements':1},files=[{'path':n,'bytes':len(v),'sha256':hashlib.sha256(v).hexdigest()} for n,v in files.items()])
    if corrupt: files['measurements.json']+=b' '
    p=Path(folder)/('dataset_source_'+name+'.zip')
    with zipfile.ZipFile(p,'w') as z:
        for n,v in files.items():z.writestr(n,v)
        z.writestr('source_manifest.json',json.dumps(manifest))
    return p


class InputTests(unittest.TestCase):
    def setUp(self):self.tmp=tempfile.TemporaryDirectory();self.folder=Path(self.tmp.name)
    def tearDown(self):self.tmp.cleanup()
    def test_default_excludes_tail(self):
        fixture(self.folder);p=core.prepare_plan(self.folder)
        self.assertEqual(p['duration_sec'],3600);self.assertEqual(p['inventory']['unique_ap_reports'],1)
    def test_same_experiment_order_and_repeat(self):
        fixture(self.folder);fixture(self.folder,'two','S2')
        p=core.prepare_plan(self.folder,[('S2',100,300),('S1',0,100),('S2',600,200)])
        self.assertEqual([c['dataset_start_sec'] for c in p['clips']],[0,300,400])
        self.assertEqual([c['boundary_before'] for c in p['clips']],[False,True,True])
    def test_duplicate_session_versions_rejected(self):
        fixture(self.folder);fixture(self.folder,'two',version='v2')
        with self.assertRaisesRegex(ValueError,'one ZIP/version'):core.prepare_plan(self.folder)
    def test_different_experiment_rejected(self):
        fixture(self.folder);fixture(self.folder,'two','S2',experiment='other')
        with self.assertRaisesRegex(ValueError,'same site and experiment'):core.prepare_plan(self.folder)
    def test_multiple_sources_require_order(self):
        fixture(self.folder);fixture(self.folder,'two','S2')
        with self.assertRaisesRegex(ValueError,'explicit ordered'):core.prepare_plan(self.folder)
    def test_overlap_invalid_and_out_of_range(self):
        fixture(self.folder)
        for clips in [[('S1',0,100),('S1',99,100)],[('S1',-1,100)],[('S1',0,0)],[('S1',3600,200)],[('S1',0,float('nan'))]]:
            with self.subTest(clips=clips),self.assertRaises(ValueError):core.prepare_plan(self.folder,clips)
    def test_adjacent_clips_allowed(self):
        fixture(self.folder);p=core.prepare_plan(self.folder,[('S1',0,60),('S1',60,60)])
        self.assertEqual(p['inventory']['unique_ap_reports'],1)
        self.assertEqual(p['inventory']['per_clip'][0]['ap_reports'],0)
    def test_boundary_mapping_does_not_scale_values(self):
        clip={'source_start_sec':90,'source_end_sec':150,'dataset_start_sec':0}
        mapped=core.interval_mapping(60,120,clip)
        self.assertEqual(mapped['source_start_sec'],60);self.assertEqual(mapped['dataset_end_sec'],30)
        self.assertTrue(mapped['truncated_start']);self.assertNotIn('bytes',mapped)
    def test_spatial_data_ignored(self):
        p=fixture(self.folder,spatial=True);src=core.read_source(p)
        self.assertEqual(set(src.measurements[0]['raw']),{'ap_traffic_reports','iperf3_sessions'})
        self.assertEqual(core.prepare_plan(self.folder)['inventory']['unique_ap_reports'],1)
        self.assertFalse(hasattr(src,'frames'))
    def test_corrupt_input_rejected(self):
        fixture(self.folder,corrupt=True)
        with self.assertRaisesRegex(ValueError,'Hash/size'):core.prepare_plan(self.folder)


if __name__=='__main__':unittest.main()
