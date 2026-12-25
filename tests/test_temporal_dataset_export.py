"""Synchronized builder contract tests; no Redis, network or hardware."""
import copy
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'tools'))
import temporal_dataset_core as core
import temporal_dataset_export as export


def tiny_source(root):
    def w(a,b):
        def t(s):return f'2026-12-05T23:{29+s//60:02d}:{s%60:02d}+08:00'
        return dict(start=t(a),end=t(b),start_offset_sec=a,end_offset_sec=b,elapsed_sec=b-a,clock_basis='UTC+08')
    def m(v):return dict(value=v,quality='valid' if v is not None else 'unavailable',unit='bytes',origin='synthetic',population='gateway bytes')
    report=dict(schema=core.SOURCE_SCHEMA,synthetic=True,report_id='r1',kind='traffic_minute',ap_id='AP3',boot_id='b1',site_id='Test',experiment_id='Trial',session_id='S1',assumption_ids=['Q1'],window=w(0,60),
        peers=[dict(peer_mac='00:11:22:33:44:55',interface_role='payload',records=[dict(category='BK',direction='ap_rx',counting_point='gateway',classification_coverage='covered',window=w(0,60),bins=[dict(window=w(i*10,(i+1)*10),bytes=m(v)) for i,v in enumerate([10,0,20,30,0,0])],minute_bytes=m(60))])],radios=[],backhaul=dict(peers=[]))
    meta=dict(schema='synthetic-ap-fixture-v0',synthetic=True,duration_sec=60,window=w(0,60))
    members={'fixture.json':meta,'assumptions.json':[dict(id='Q1',status='pending_feasibility_evaluation')],
             'source/identity.json':{},'source/provenance.json':{}}
    raw={n:json.dumps(v).encode() for n,v in members.items()}
    for n,rows in {'ap_minute_reports.jsonl':[report],'ap_status_reports.jsonl':[], 'delivery_trace.jsonl':[],
                   'source/planned_commands.jsonl':[], 'generation_reference_NOT_LEARNER_INPUT.jsonl':[], 'source/ap_records.jsonl':[]}.items():
        raw[n]=''.join(json.dumps(x)+'\n' for x in rows).encode()
    path=Path(root)/'fixture.zip';write_source(path,raw)
    return path,raw


def write_source(path,raw):
    with zipfile.ZipFile(path,'w') as z:
        for n,v in raw.items():z.writestr(n,v)
        z.writestr('manifest.json',json.dumps({n:hashlib.sha256(v).hexdigest() for n,v in raw.items()}))


class ExportTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path,self.raw=tiny_source(self.tmp.name)
        self.sources=core.load_sources([self.path])
    def build(self,clips=()):return export.build_data(self.sources,core.plan_clips(self.sources,clips))
    def test_native_bins_and_alternative_total(self):
        d=self.build();rows=d['observations']
        self.assertEqual([x['measurement']['value'] for x in rows],[10,0,20,30,0,0,60])
        self.assertEqual([x['representation'] for x in rows],['native_bin']*6+['minute_total'])
        self.assertEqual(len({x['accounting_group_id'] for x in rows}),1)
        self.assertEqual(rows[0]['measurement_window']['start'],'2026-12-05T23:29:00+08:00')
    def test_partial_clip_preserves_full_counter(self):
        rows=self.build([('S1',5,10)])['observations']
        self.assertEqual(rows[0]['measurement']['value'],10)
        self.assertEqual(rows[0]['elapsed_sec'],10)
        self.assertEqual(rows[0]['dataset_start_sec'],0)
        self.assertFalse(rows[0]['usable_for_learning'])
        self.assertEqual(rows[-1]['measurement']['value'],60)
    def test_reordered_disjoint_clips_have_boundaries(self):
        d=self.build([('S1',30,20),('S1',0,20)])
        self.assertEqual(d['dataset']['duration_sec'],40)
        self.assertTrue(d['clips'][1]['boundary_before'])
        self.assertFalse(d['clips'][1]['continuity_with_previous'])
        self.assertEqual(d['clips'][1]['dataset_start_sec'],20)
    def test_overlap_and_multiple_versions_rejected(self):
        with self.assertRaisesRegex(ValueError,'Overlapping'):self.build([('S1',0,30),('S1',20,10)])
        with self.assertRaisesRegex(ValueError,'one ZIP'):core.load_sources([self.path,self.path])
    def test_hash_tampering_rejected(self):
        with zipfile.ZipFile(self.path,'a') as z:z.writestr('extra','bad')
        with self.assertRaisesRegex(ValueError,'inventory'):core.read_source(self.path)
    def test_retried_report_deduplicated_and_conflict_rejected(self):
        raw=copy.deepcopy(self.raw);row=json.loads(raw['ap_minute_reports.jsonl'])
        raw['ap_minute_reports.jsonl']=(json.dumps(row)+'\n') .encode()*2
        write_source(self.path,raw);self.assertEqual(len(core.read_source(self.path).reports),1)
        other=copy.deepcopy(row);other['boot_id']='other'
        raw['ap_minute_reports.jsonl']=(json.dumps(row)+'\n'+json.dumps(other)+'\n').encode()
        write_source(self.path,raw)
        with self.assertRaisesRegex(ValueError,'Conflicting'):core.read_source(self.path)
    def test_unknown_not_zero_and_reference_isolation(self):
        s=self.sources['S1'];rec=s.reports[0]['peers'][0]['records'][0]
        rec['bins'][0]['bytes'].update(value=None,quality='unavailable')
        s.references['generation_labels']=[dict(secret_period=5)]
        d=self.build();self.assertIsNone(d['observations'][0]['measurement']['value'])
        self.assertFalse(d['observations'][0]['usable_for_learning'])
        self.assertNotIn('secret_period',json.dumps(d['observations']))
        self.assertFalse(d['validation_references'][0]['learner_input'])
    def test_real_firmware_and_nonempty_unmapped_backhaul_rejected(self):
        self.sources['S1'].reports[0]['backhaul']['peers']=[dict(peer_ap='AP4')]
        with self.assertRaisesRegex(ValueError,'backhaul'):self.build()
        raw=copy.deepcopy(self.raw);row=json.loads(raw['ap_minute_reports.jsonl']);row['schema']='real-unconfirmed'
        raw['ap_minute_reports.jsonl']=json.dumps(row).encode();write_source(self.path,raw)
        with self.assertRaisesRegex(ValueError,'mapper'):core.read_source(self.path)
    def test_deterministic_zip_and_no_overwrite(self):
        d=self.build();a=Path(self.tmp.name)/'a.zip';b=Path(self.tmp.name)/'b.zip'
        export.write_package(a,d);export.write_package(b,d)
        self.assertEqual(a.read_bytes(),b.read_bytes())
        with self.assertRaises(FileExistsError):export.write_package(a,d)
    def test_clock_and_nonfinite_rejected(self):
        s=self.sources['S1'];s.reports[0]['peers'][0]['records'][0]['bins'][0]['window']['end_offset_sec']=11
        with self.assertRaisesRegex(ValueError,'clocks'):self.build()
        with self.assertRaises(ValueError):core.loads('{"v":1e999}')

if __name__=='__main__':unittest.main()
