import importlib.util
import json
from pathlib import Path
import sys
import types
import unittest
from datetime import datetime
from unittest.mock import MagicMock, patch
from fastapi.testclient import TestClient
from fastapi import FastAPI

class ReceiverTests(unittest.TestCase):
    def setUp(self):
        self.redis = MagicMock()
        self.redis.pipeline.return_value.__enter__.return_value = self.redis
        config = types.SimpleNamespace(r=self.redis, KEY_EXPERIMENT_REGISTRY="registry:experiment", TIME_FMT='%Y-%m-%d-%H:%M:%S', AP_UPLINK_MAXLEN=1000,
            KEY_REGISTRY='registry', key_scanner_meta=lambda s:'meta:'+s, key_ap_uplink_stream=lambda s:'uplink:'+s)
        utility = types.SimpleNamespace(parse_local_dt=lambda s:datetime.strptime(s,config.TIME_FMT),
            local_ts=lambda:'2026-11-13-10:00:00',normalize_mac=lambda s:s.lower())
        deps={'config':config,'utility':utility,'m1Registry':types.SimpleNamespace(require_whitelisted=lambda s:None),
            'm4Commands':types.SimpleNamespace(_collect_due_commands=lambda **kw:{'commands':[],'skipped':0})}
        path=Path(__file__).resolve().parents[1]/'m6AP.py'
        if not path.exists(): path=Path('m6AP.py')
        spec=importlib.util.spec_from_file_location('ap_receiver_test_subject',path)
        module=importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules,deps): spec.loader.exec_module(module)
        app=FastAPI();app.include_router(module.router);self.client=TestClient(app)
        self.times={'time_start':'2026-11-13-09:59:00','time_end':'2026-11-13-10:00:00'}
    def stored(self):return json.loads(self.redis.xadd.call_args.args[1]['payload_text'])
    def test_v2_preserves_nested_null_and_future_fields(self):
        body=dict(self.times,format_version=2,radios=[{'channel_time_ms':{'value':None,'type':'unavailable'}}],
            peers=[{'peer_mac':'aa','records':[{'direction':'ap_rx','category':'BACKHAUL','packets':{'value':2,'type':'measured'}},{'direction':'ap_rx','category_coverage':{'uncovered_packets':{'value':None}}}]}],future={'x':[None,False,0]})
        response=self.client.post('/ap/traffic/AP6',json=body)
        self.assertEqual(response.status_code,200,response.text);self.assertEqual(self.stored(),body)
        self.assertEqual(response.json()['record_count'],2)
    def test_v3_controller_reports_round_trip(self):
        sample = Path(__file__).with_name("fixtures") / "ap_samples.json"
        first, second = json.loads(sample.read_text(encoding="utf-8"))["traffic_reports"]
        self.assertEqual(first["time_end_utc"], second["time_start_utc"])
        for report in (first, second):
            self.assertEqual(report["format_version"], 3)
            self.assertEqual(len(report["windows_10s"]), 6)
            result = self.client.post("/ap/traffic/AP1", json=report)
            self.assertEqual(result.status_code, 200, result.text)
            self.assertEqual(self.stored(), report)
            count = sum(len(p["records"]) for p in report["peers"])
            self.assertEqual(result.json()["record_count"], count)
            self.assertEqual(self.redis.xadd.call_args.args[1]["record_count"], str(count))
            self.assertEqual(self.redis.hset.call_args.kwargs["mapping"]["last_ap_record_count"], str(count))
        self.assertEqual(self.redis.xadd.call_count, 2)

    def test_v3_partial_agent_preserves_missing_reset_and_recovery(self):
        # Constructed edge case. The captured reports are both from a controller.
        body = dict(self.times, format_version=3, complete=False, gateway_stations=None,
                    radios=[{"channel_time_10s":[{"status":"reset", "active_ms":None}]}],
                    peers=[{"records":[], "increments_10s":[
                        {"window":0, "status":"missing", "tx_bytes":None},
                        {"window":1, "status":"ok", "tx_bytes":0, "duration_s":20, "spans":2}]}],
                    departed_peers=[{"increments_10s":[]}], future={"raw":[None,False,0]})
        result = self.client.post("/ap/traffic/AP6", json=body)
        self.assertEqual(result.status_code, 200, result.text)
        self.assertEqual(result.json()["record_count"], 0)
        self.assertEqual(self.stored(), body)

    def test_reject_unknown_versions_and_malformed_peer_envelopes(self):
        for version in (True, 0, 4, "3", 3.0, None):
            body = dict(self.times, format_version=version, radios=[], peers=[])
            self.assertEqual(self.client.post("/ap/traffic/AP1", json=body).status_code, 422)
        for peers in (None, [None], [{"records":None}], [{"records":[1]}]):
            body = dict(self.times, format_version=3, radios=[], peers=peers)
            self.assertEqual(self.client.post("/ap/traffic/AP1", json=body).status_code, 422)
        self.redis.xadd.assert_not_called()

    def test_explicit_version_one(self):
        body = dict(self.times, format_version=1, records=[])
        self.assertEqual(self.client.post("/ap/traffic/AP1", json=body).status_code, 200)
        self.assertEqual(self.stored(), body)

    def test_legacy_preserved(self):
        body=dict(self.times,records=[{'sta_mac':'aa','ac':'BK','avg_frame_duration_us':48.8,'frame_count':3,'future':None}])
        self.assertEqual(self.client.post('/ap/traffic/AP1',json=body).status_code,200)
        self.assertEqual(self.stored(),body)
    def test_empty_legacy(self):
        self.assertEqual(self.client.post('/ap/traffic/AP1',json=self.times).status_code,200)
        self.assertEqual(self.stored()['records'],[])
    def test_invalid_reports_not_queued(self):
        for extra in [{'format_version':3},{'format_version':2,'radios':[]},{'records':[{'sta_mac':'aa'}]},
                      {'format_version':2,'radios':[],'peers':[{'records':None}]}]:
            self.assertEqual(self.client.post('/ap/traffic/AP1',json=dict(self.times,**extra)).status_code,422)
        self.redis.xadd.assert_not_called()
    def test_invalid_timestamp_not_queued(self):
        self.assertEqual(self.client.post('/ap/traffic/AP1',json=dict(self.times,time_end='bad')).status_code,400)
        self.redis.xadd.assert_not_called()
    def test_storage_failure_not_acknowledged(self):
        self.redis.xadd.side_effect=RuntimeError('offline')
        self.assertEqual(self.client.post('/ap/traffic/AP1',json=self.times).status_code,500)
    def test_status_new_fields_and_disconnect(self):
        macs={'backhaul_sta':{'6g':'aa'},'backhaul_bss':{'6g':'bb'}}
        body={'time':'2026-11-13-10:00:00','status':{'mac':'AA','backhaul_mac':'bb','wireless_macs':macs}}
        self.assertEqual(self.client.post('/ap/poll/AP6',json=body).status_code,200)
        meta=self.redis.hset.call_args.kwargs['mapping']
        self.assertEqual(meta['backhaul_mac'],'bb');self.assertEqual(json.loads(meta['wireless_macs_json']),macs)
        body['status']['backhaul_mac']=''
        self.client.post('/ap/poll/AP6',json=body)
        self.assertEqual(self.redis.hset.call_args.kwargs['mapping']['backhaul_mac'],'')
    def test_old_status_optional_fields_not_erased(self):
        self.client.post('/ap/poll/AP1',json={'time':'2026-11-13-10:00:00','status':{'mac':'AA'}})
        meta=self.redis.hset.call_args.kwargs['mapping']
        self.assertNotIn('backhaul_mac',meta);self.assertNotIn('wireless_macs_json',meta)

if __name__=='__main__':unittest.main()
