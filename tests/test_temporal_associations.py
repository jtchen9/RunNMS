"""Real archive shape, manufactured evidence; never connects to an AP or Redis."""
import copy
import csv
import io
from datetime import datetime, timezone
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

ORIGIN = 1800000000
BSSID = 'aa:bb:cc:dd:ee:01'


def iso(t):
    return datetime.fromtimestamp(ORIGIN+t,timezone.utc).isoformat()


def robot(report='r1', t=10, valid=True, connected=True):
    payload = dict(iface='ax0',iface_mac='00:11:22:33:44:55',association_valid=valid,
                   connected=connected,assoc_bssid=BSSID if connected else '',freq_mhz=5180 if connected else None)
    return dict(robot_id='robot1',wifi_interfaces=dict(payload=payload,control=dict(iface='pi0',connected=True,assoc_bssid=BSSID)),
                status_timing=dict(robot=dict(report_id=report,scanner='robot1',started_epoch=ORIGIN+t-.5,
                     completed_epoch=ORIGIN+t,elapsed_sec=.48,time_basis='epoch_seconds',clock_step_sec=0),nms_received_epoch=ORIGIN+t+1))


def frame(r, t=12):
    return dict(time_local=iso(t),snapshot=dict(history_source='nms',nms_id='NMS1',robots=[r],
        aps=[dict(ap_id='AP3',interfaces=[],associations=[dict(sta_mac='00:11:22:33:44:55',bssid='aa:bb:cc:dd:ee:02')],location={'x':1})],
        forward_timing=dict(web_received_epoch=ORIGIN+t+.2)))


def source_zip(path, frames, sheet=b'not learner input\n'):
    identity=dict(site_id='Test',experiment_id='Association',session_id='S1',session_uid='S1_v1')
    meta=dict(**identity,start_at=iso(0),end_at=iso(120),to_time=iso(122))
    members={n+'.json':core.canonical(v).encode() for n,v in dict(session_meta=meta,archive_meta=meta,
        registration_meta=identity,frames=frames,measurements=[dict(raw=dict(items=[{'RSSI':'skip'}],
        ap_traffic_reports=[{'ap_id':'AP3','raw':{'bytes':123}}],iperf3_sessions=[{'session_id':'ground-truth'}]))]).items()}
    if sheet is not None:
        members['CommandSheet.csv'] = sheet
    manifest=dict(schema_version='datalake-radiomap-source-v1',**identity,
        files=[dict(path=n,bytes=len(v),sha256=hashlib.sha256(v).hexdigest()) for n,v in members.items()])
    with zipfile.ZipFile(path,'w') as z:
        for n,v in members.items():z.writestr(n,v)
        z.writestr('source_manifest.json',core.canonical(manifest))
    return path


class AssociationExportTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'source.zip'
    def build(self,frames,clips=()):
        source_zip(self.path,frames)
        sources=core.load_sources([self.path])
        return export.build_data(sources,core.plan_clips(sources,clips))
    def payload(self,d):return [x for x in d['robot_associations'] if x['interface_role']=='payload']
    def plan_data(self, sheet, clips=()):
        source_zip(self.path, [frame(robot())], sheet)
        sources = core.load_sources([self.path])
        return export.build_data(sources, core.plan_clips(sources, clips))

    def sheet(self, *commands):
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(['scanner', 't_offset_sec', 'category', 'action', 'args_json', '', ''])
        writer.writerow(['robot1', 0, 'scan', 'scan.start', '{}'])
        for offset, args in commands:
            writer.writerow(['robot1', offset, 'traffic', 'traffic.session.start', args])
        return buf.getvalue().encode('utf-8-sig')

    def test_export_unexecuted_plan_and_keep_actual_result_separate(self):
        args = dict(session_id='no-result', protocol='udp', ac='vi', reverse=False,
                    bitrate='5M', duration_sec=60, packet_size=1200, parallel=1, report_interval_sec=10)
        data = self.plan_data(self.sheet((20, json.dumps(dict(args, private='ignore')))))
        output = self.path.with_name('out.zip')
        export.write_package(output, data)
        with zipfile.ZipFile(output) as z:
            rows = list(map(json.loads, z.read('references/validation_references.jsonl').splitlines()))
        self.assertEqual(data['capabilities'][0]['planned_commands'], 'available')
        self.assertEqual(data['dataset']['counts']['validation_references'], 2)
        actual, plan = rows
        self.assertEqual(actual['kind'], 'iperf3_result')
        self.assertEqual(actual['data'], {'session_id': 'ground-truth'})
        self.assertEqual(plan['kind'], 'planned_commands')
        self.assertIs(plan['learner_input'], False)
        self.assertEqual(plan['clock'], 'original_experiment')
        command = plan['data']
        self.assertEqual(command['args'], args)
        self.assertEqual(command['scanner'], 'robot1')
        self.assertEqual(command['source_row'], 3)
        self.assertEqual(command['session_id'], 'S1')
        self.assertEqual(command['source_offset_sec'], 20)
        self.assertNotIn('no-result', core.canonical(data['records']))

    def test_clip_overlap_and_distinct_stable_plan_ids(self):
        args = json.dumps(dict(session_id='A', duration_sec=60, protocol='tcp', reverse=True))
        sheet = self.sheet((0, args), (60, args))
        clips = [('S1', 10, 10), ('S1', 50, 10)]
        def plans():
            sources = core.load_sources([self.path])
            d = export.build_data(sources, core.plan_clips(sources, clips))
            return [r for r in d['validation_references'] if r['kind']=='planned_commands']
        source_zip(self.path, [], sheet)
        rows = plans()
        self.assertEqual(rows, plans())
        self.assertEqual(len(rows), 2)
        self.assertNotEqual(rows[0]['reference_id'], rows[1]['reference_id'])
        self.assertEqual([r['data']['dataset_offset_sec'] for r in rows], [-10, -40])
        overlap = rows[1]['data']['overlap']
        self.assertTrue(overlap['truncated_start'])
        self.assertFalse(overlap['truncated_end'])
        self.assertEqual((overlap['dataset_start_sec'], overlap['dataset_end_sec']), (10, 20))

    def test_missing_empty_and_partial_plans(self):
        for sheet, expected in [(None, 'unavailable'), (b'legacy', 'unavailable'),
                                (self.sheet(), 'available')]:
            d = self.plan_data(sheet)
            self.assertEqual(d['capabilities'][0]['planned_commands'], expected)
            self.assertEqual(len(d['validation_references']), 1)
        d = self.plan_data(self.sheet((0, '{'), ('nan', '{"duration_sec":60}'),
                                     (10, '{"duration_sec":false}'), (20, '{"duration_sec":60}')))
        self.assertEqual(d['capabilities'][0]['planned_commands'], 'partial')
        self.assertEqual(len(d['validation_references']), 2)

    def test_delayed_repeated_report_and_separate_delivery(self):
        r=robot();d=self.build([frame(r,12),frame(r,80)],[('S1',0,20)])
        rows=self.payload(d);self.assertEqual(len(rows),1);row=rows[0]
        self.assertEqual(row['dataset_offset_sec'],10);self.assertEqual(row['collection_elapsed_sec'],.48)
        delivery=[x for x in d['deliveries'] if x['source_record_id']==row['source_record_id']]
        self.assertEqual(len(delivery),2);self.assertAlmostEqual(delivery[-1]['web_available_offset_sec'],80.2)
        self.assertFalse(row['boundary_context'])
    def test_disconnected_payload_with_connected_control(self):
        d=self.build([frame(robot(connected=False))]);p=self.payload(d)[0]
        self.assertIs(p['connected'],False);self.assertIs(p['association_valid'],True);self.assertIsNone(p['assoc_bssid'])
        self.assertTrue(next(x for x in d['robot_associations'] if x['interface_role']=='control')['connected'])
    def test_invalid_legacy_missing_and_no_time_substitution(self):
        a=robot(valid=False,connected=False);b=robot('r2',30);b['wifi_interfaces']['payload'].pop('association_valid')
        b.pop('status_timing');b['last_status_report']=iso(30)
        c=dict(robot_id='robot1',wifi_status={'connected':True},wifi_interfaces={'control':{'connected':True}})
        d=self.build([frame(a),frame(b,32),frame(c,42)])
        p=self.payload(d);self.assertEqual(len(p),2)
        legacy=next(x for x in p if x['report_id'] is None)
        self.assertIsNone(legacy['observed_at']);self.assertIsNone(legacy['dataset_offset_sec'])
        self.assertIsNone(legacy['association_valid']);self.assertEqual(legacy['identity_quality'],'archive_occurrence')
        self.assertEqual(d['capabilities'][0]['coverage']['robot1/payload']['missing_interface'],1)
    def test_conflict_preserved_and_transition_not_collapsed(self):
        a=robot();b=robot('r2',15);b['wifi_interfaces']['payload']['assoc_bssid']='aa:bb:cc:dd:ee:03'
        d=self.build([frame(a),frame(b,17)])
        self.assertEqual({x['assoc_bssid'] for x in self.payload(d)},{BSSID,'aa:bb:cc:dd:ee:03'})
        ap=next(r for r in d['records'] if r['kind']=='archive_ap_status')
        self.assertEqual(ap['data']['associations'][0]['bssid'],'aa:bb:cc:dd:ee:02')
        self.assertNotIn('location',ap['data']);self.assertNotIn('RSSI',core.canonical(d))
        self.assertEqual(d['topology'],[]);self.assertEqual(d['observations'],[])
    def test_reused_report_conflict_is_not_overwritten(self):
        a=robot();b=copy.deepcopy(a);b['wifi_interfaces']['payload']['connected']=False
        with self.assertRaisesRegex(ValueError,'Conflicting repeated'):self.build([frame(a),frame(b)])
    def test_clips_context_and_untimed_evidence(self):
        d=self.build([frame(robot('a',5)),frame(robot('b',25),27),frame(robot('c',45),47)], [('S1',20,20),('S1',0,20)])
        p=self.payload(d);inside=[x for x in p if x['boundary_context'] is False]
        self.assertEqual(sorted((x['clip_id'],x['dataset_offset_sec']) for x in inside),[('clip_001',5),('clip_002',25)])
        self.assertEqual(len({x['source_record_id'] for x in p}),3)
    def test_clock_anomaly_and_missing_delivery_preserved(self):
        r=robot();r['status_timing']['robot']['clock_step_sec']=1
        f=frame(r);f['snapshot'].pop('forward_timing')
        d=self.build([f]);p=self.payload(d)[0]
        self.assertEqual(p['timing_quality'],'invalid');self.assertIsNone(p['observed_at'])
        self.assertIsNone(d['deliveries'][0]['web_available_offset_sec'])
    def test_hash_and_identity_validation(self):
        source_zip(self.path,[frame(robot())])
        with zipfile.ZipFile(self.path,'a') as z:z.writestr('unexpected',b'x')
        with self.assertRaisesRegex(ValueError,'inventory'):core.read_source(self.path)
        r=robot();r['status_timing']['robot']['scanner']='wrong'
        with self.assertRaisesRegex(ValueError,'identity'):self.build([frame(r)])
    def test_archive_bounds_and_output_roundtrip(self):
        d=self.build([frame(robot())]);self.assertEqual(d['dataset']['duration_sec'],120)
        p=Path(self.tmp.name)/'dataset.zip';export.write_package(p,d)
        with zipfile.ZipFile(p) as z:
            self.assertIn('robot_associations.jsonl',z.namelist())
            self.assertEqual(len(z.read('robot_associations.jsonl').splitlines()),2)

if __name__=='__main__':unittest.main()
