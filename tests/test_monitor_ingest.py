import copy
import time
import json
import math
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch, Mock
import fakeredis
import importlib.util
import ast
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from fastapi import FastAPI
from fastapi.testclient import TestClient

import m3Ingest as ingest
from tools.radiomap_export_core import merge_monitor_records


def stats(value, count=2):
    return dict(samples=count if value is not None else 0, mean_power_dbm=value,
                median_dbm=value, min_dbm=value, max_dbm=value)


def report():
    row = dict(bssid='ae:91:9b:ff:fa:d0', ssid='test', reported_frequency_mhz=5180,
               profile_primary_mhz=5180, subtype=8, phy='legacy', legacy_rate_mbps=6,
               first_epoch=100, last_epoch=103, paired_samples=0, rssi_0=stats(-50), rssi_1=stats(None))
    return dict(schema=ingest.SCHEMA, report_id='a'*32, status='completed', restore_ok=True,
                started_epoch=99, completed_epoch=110,
                measurements=dict(schema='ax210-monitor-survey-1', normalization_applied=False, entries=[row]))


class Catalog:
    def lookup(self, row):
        if row.get('bssid') == 'unknown':
            return None, 'unknown_bssid'
        return {'assumed_total_target_dbm': 26, 'source_profile_id': 'test-profile',
                'assumed_tx_chains': 4}, ''


class IngestTests(unittest.TestCase):
    def setUp(self):
        self.db = fakeredis.FakeRedis(decode_responses=True)
        self.cfg = NS(r=self.db, KEY_EXPERIMENT_REGISTRY="registry:experiment", UPLOAD_BATCH_MAX_BYTES=100000, key_uplink_stream=lambda s:'uplink:'+s)
        p=patch.object(ingest, 'BeaconCatalog', return_value=Catalog());p.start();self.addCleanup(p.stop)

    def test_normalization_preserves_raw_and_null_and_provenance(self):
        original=report(); normalized=ingest.normalize(original)
        entry=ingest.make_item(normalized,'echo','now')['entries'][0]
        self.assertEqual(entry['RSSI_0'], -50)
        self.assertEqual(entry['normalized_RSSI_0'], -56)
        self.assertIsNone(entry['RSSI_1']);self.assertIsNone(entry['normalized_RSSI_1'])
        self.assertEqual(entry['samples_1'], 0)
        self.assertEqual(entry['measurement_groups'][0]['normalization']['source_profile_id'], 'test-profile')
        self.assertNotIn('RSSI_0', original['measurements']['entries'][0])

    def test_rate_groups_use_sample_weighted_power_not_db_average(self):
        source=report(); second=copy.deepcopy(source['measurements']['entries'][0])
        second.update(rssi_0=stats(-40,6), legacy_rate_mbps=12)
        source['measurements']['entries'].append(second)
        item=ingest.make_item(ingest.normalize(source),'echo','now')
        self.assertEqual(len(item['entries']),1)
        entry=item['entries'][0]
        self.assertAlmostEqual(entry['RSSI_0'],10*math.log10((2*10**-5+6*10**-4)/8))
        self.assertEqual(entry['samples_0'],8)
        self.assertEqual(len(entry['measurement_groups']),2)

    def test_unknown_bssid_keeps_raw_without_normalization(self):
        source=report();source['measurements']['entries'][0]['bssid']='unknown'
        entry=ingest.make_item(ingest.normalize(source),'echo','now')['entries'][0]
        self.assertEqual(entry['normalization_status'],'unknown_bssid')
        self.assertIsNone(entry['normalized_RSSI_0'])

    def test_immediate_retry_does_not_queue_twice(self):
        source = report()
        ingest.accept(source, 'echo', self.cfg, 'now')
        self.assertTrue(ingest.accept(source, 'echo', self.cfg, 'later')['duplicate'])
        self.assertEqual(self.db.xlen('uplink:echo'), 1)
        self.assertEqual(list(self.db.scan_iter('nms:monitor:receipt:*')), [])
        self.assertTrue(self.db.exists('nms:monitor:latest:echo'))
        self.assertIn(self.db.ttl('nms:monitor:latest:echo'), (172799, 172800))
        self.assertIn(self.db.ttl('uplink:echo'), (172799, 172800))

    def test_multipart_retry_after_another_scan(self):
        a = report()
        row = a['measurements']['entries'][0]
        a['measurements']['entries'] = [{**row, 'bssid': f'02:00:00:00:00:{i:02x}'} for i in range(80)]
        a['move2scan'] = {'attempt': 1, 'pose': {'x_m': 2.0}}
        timing = {'send_attempt_epoch': 111.1, 'nms_received_epoch': 111.2}
        first = ingest.accept(a, 'echo', self.cfg, 'first', timing=timing)
        self.assertGreater(first['parts'], 1)
        b = dict(report(), report_id='b'*32)
        ingest.accept(b, 'echo', self.cfg, 'second')
        self.assertTrue(ingest.accept(a, 'echo', self.cfg, 'retry')['duplicate'])
        rows = self.db.xrange('uplink:echo')
        self.assertEqual(len(rows), first['parts'] + 1)
        for number, (_, fields) in enumerate(rows[:-1], 1):
            meta = json.loads(fields['payload_text'])['item']['monitor_report']
            self.assertEqual((meta['part'], meta['parts']), (number, first['parts']))
            self.assertEqual(meta['transport_timing'], timing)
            self.assertEqual(meta['move2scan'], a['move2scan'])
        self.assertEqual(json.loads(self.db.get('nms:monitor:latest:echo'))['report_id'], 'b'*32)
        self.assertGreater(self.db.ttl('nms:monitor:recent:echo'), 0)

    def test_large_report_chunks_atomically_and_reassembles_for_export(self):
        source=report(); row=source['measurements']['entries'][0]
        source['measurements']['entries']=[{**copy.deepcopy(row),'bssid':f'02:00:00:00:00:{i:02x}'} for i in range(80)]
        receipt=ingest.accept(source,'echo',self.cfg,'now')
        self.assertGreater(receipt['parts'],1)
        items=[json.loads(fields['payload_text'])['item'] for _,fields in self.db.xrange('uplink:echo')]
        self.assertTrue(all(len(ingest.dumps(i).encode())<100000 for i in items))
        records=[(1,{'measurement_id':str(i)},0,item) for i,item in enumerate(items)]
        merged=merge_monitor_records(records + [records[0]])
        self.assertEqual(len(merged),1)
        self.assertEqual(len(merged[0][3]['entries']),80)
        self.assertEqual(merged[0][3]['monitor_report']['status'],'completed')
        self.assertEqual(merge_monitor_records(records[:-1])[0][3]['monitor_report']['status'],'incomplete_report')

    def test_empty_skipped_report_is_not_discarded(self):
        source=report();source['status']='skipped_busy';source['measurements']['entries']=[]
        ingest.accept(source,'echo',self.cfg,'now')
        item=json.loads(self.db.xrange('uplink:echo')[0][1]['payload_text'])['item']
        self.assertEqual(item['entries'],[])
        self.assertEqual(item['monitor_report']['status'],'skipped_busy')

    def test_bad_tables_retain_raw_evidence(self):
        with patch.object(ingest,'BeaconCatalog',side_effect=ValueError('bad table')):
            source=ingest.normalize(report())
        entry=ingest.make_item(source,'echo','now')['entries'][0]
        self.assertEqual(entry['RSSI_0'],-50)
        self.assertIsNone(entry['normalized_RSSI_0'])
        self.assertEqual(entry['normalization_status'],'normalization_unavailable')

    def test_http_ingest_and_read_only_latest(self):
        spec=importlib.util.spec_from_file_location('monitor_routes_test',Path(__file__).resolve().parents[1]/'m3Ingest.py')
        module=importlib.util.module_from_spec(spec)
        with patch.dict('sys.modules',{'config':self.cfg, 'utility':NS(local_ts=lambda:'now'),
                                      'm1Registry':NS(require_whitelisted=lambda name: None)}):
            spec.loader.exec_module(module)
        module.BeaconCatalog = ingest.BeaconCatalog
        app=FastAPI();app.include_router(module.router)
        with TestClient(app) as client:
            response=client.post('/ingest_monitor/echo',json=report(),
                                 headers={'X-Scan-Send-Epoch': '110.125'})
            self.assertEqual(response.status_code,200,response.text)
            self.assertEqual(response.json()['report_id'],'a'*32)
            self.assertEqual(client.post('/ingest_monitor/echo',json=report()).status_code,200)
            self.assertEqual(list(self.db.scan_iter('nms:monitor:receipt:*')), [])
            latest=client.get('/scan/monitor/latest/echo').json()
            self.assertEqual(latest['transport_timing']['send_attempt_epoch'], 110.125)
            self.assertGreater(latest['transport_timing']['nms_received_epoch'], 110.125)
            self.assertEqual(latest['started_epoch'], 99)
            self.assertEqual(latest['observations'][0]['normalized_RSSI_0'],-56)
            self.assertEqual(client.post('/ingest_monitor/echo',json={}).status_code,422)

    def test_northbound_preserves_new_fields_and_retries_until_history_accepts(self):
        ingest.accept(report(),'echo',self.cfg,'now')
        self.cfg.KEY_REGISTRY='registry';self.cfg.NMS_ID='Office';self.cfg.TIME_FMT='%Y-%m-%d-%H:%M:%S'
        self.cfg.KEY_NB_LAST_UPLOAD='last-upload';self.cfg.KEY_NB_LAST_RESULT='last-result'
        self.db.sadd('registry','echo')
        sent=[]
        def post(items, **kw):
            sent.extend(copy.deepcopy(items));return False,'retry',0,0
        env=dict(config=self.cfg, utility=NS(local_ts=lambda:'now',
            _json_bytes=lambda obj:len(ingest.dumps(obj).encode()),
            _safe_parse_entries_list=lambda text:json.loads(text) if isinstance(json.loads(text),list) else None),
            json=json,Dict=Dict,List=List,Any=Any,_build_experiment_snapshot=lambda:{},
            _northbound_lab_id=lambda:'Office',_post_upload_scan_batch=post,
            _collect_iperf3_sessions_for_upload=lambda **kw:([],[],0))
        source=Path(__file__).resolve().parents[1]/'m5Northbound.py'
        fn=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef) and n.name=='_northbound_upload_scans_once')
        exec(compile(ast.Module([fn],[]),str(source),'exec'),env)
        env['_northbound_upload_scans_once']()
        self.assertEqual(self.db.xlen('uplink:echo'),1)
        self.assertEqual(sent[0]['entries'][0]['normalized_RSSI_0'],-56)
        self.assertEqual(sent[0]['monitor_report']['report_id'],'a'*32)
        env['_post_upload_scan_batch']=lambda items,**kw:(True,'ok',len(items),0)
        env['_northbound_upload_scans_once']()
        self.assertEqual(self.db.xlen('uplink:echo'),0)


    def test_old_web_backend_cannot_acknowledge_new_format(self):
        self.cfg.NMS_ID='Office';self.cfg.TIME_FMT='fmt';self.cfg.WEB_NMS_UPLOAD_URL='http://unused'
        self.cfg.KEY_NB_LAST_UPLOAD_PAYLOAD='debug';self.cfg.NB_DEBUG_TTL_SEC=60
        requests=Mock()
        requests.post.return_value.json.return_value={'status':'ok','accepted':1}
        env=dict(Dict=Dict,List=List,Any=Any,Optional=Optional,Tuple=Tuple,json=json,
                 config=self.cfg,utility=NS(local_ts=lambda:'now'),requests=requests,
                 time=time,_stamp_forward=lambda payload:None,_forward_slot=NS(get=lambda:None),
                 _northbound_lab_id=lambda:'Office',_build_experiment_snapshot=lambda:{},
                 _upload_json_bytes=lambda obj:ingest.dumps(obj).encode(),_web_headers=lambda:{})
        source=Path(__file__).resolve().parents[1]/'m5Northbound.py'
        fn=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef) and n.name=='_post_upload_scan_batch')
        exec(compile(ast.Module([fn],[]),str(source),'exec'),env)
        post=env['_post_upload_scan_batch']
        self.assertTrue(post([{'entries':[]}])[0])
        self.assertFalse(post([{'entries':[],'monitor_report':{}}])[0])
        requests.post.return_value.json.return_value={'status':'ok','accepted':1,'monitor_report_protocol':ingest.SCHEMA}
        self.assertTrue(post([{'entries':[],'monitor_report':{}}])[0])


if __name__ == '__main__':
    unittest.main()
