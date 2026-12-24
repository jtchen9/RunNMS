"""Heartbeat cannot consume commands; contact freshness preserves fixed deadlines."""
import ast
from datetime import datetime
import importlib.util
from pathlib import Path
from types import SimpleNamespace as NS
import unittest
from unittest.mock import Mock, patch
from typing import Dict, Any

from fastapi import APIRouter, FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
from pydantic import BaseModel, Field

import json
import time

ingest_workload = Mock(return_value={})

ROOT = Path(__file__).resolve().parents[1]


tree = ast.parse((ROOT / 'm4Commands.py').read_text())
nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef)
         and n.name in ("record_heartbeat", "_status_fields")]
exec(compile(ast.Module(nodes, []), 'm4Commands.py', 'exec'))


class HeartbeatTests(unittest.TestCase):
    def test_timing_is_independent_of_contact(self):
        for route in ("poll", "heartbeat"):
            self.assertEqual(_status_fields({}, 21, "now", route), {})
            self.assertEqual(_status_fields({"mechanical_workload": {}}, 21, "now", route), {})
            report = {"wifi_status": {"connected": False}}
            legacy = _status_fields(report, 21, "now", route)
            self.assertIsNone(json.loads(legacy["status_timing_json"])["robot"])
            report["status_timing"] = {"scheduled_epoch": 10, "started_epoch": 10.02}
            current = _status_fields(report, 21, "now", route)
            self.assertEqual(json.loads(current["status_timing_json"]),
                             {"robot": report["status_timing"], "nms_received_epoch": 21,
                              "route": route})

    def test_heartbeat_only_writes_status_and_liveness(self):
        db = Mock()
        config = NS(r=db, key_scanner_meta=lambda s:'meta:'+s, KEY_REGISTRY='registry')
        registry = Mock()
        result = record_heartbeat('echo', {'wifi_status': {'connected': True}},
                                  '192.168.11.175', config,
                                  NS(local_ts=lambda:'2026-12-01-10:00:00'), registry)
        self.assertEqual(result['protocol'], 'native-control-v1')
        registry.require_whitelisted.assert_called_once_with('echo')
        self.assertEqual([c[0] for c in db.method_calls], ['hset', 'sadd'])
        fields = db.hset.call_args.kwargs['mapping']
        self.assertEqual(fields['last_control_heartbeat_ip'], '192.168.11.175')
        self.assertNotIn('last_poll', fields)
        self.assertNotIn('commands', result)

    def test_unregistered_robot_cannot_update_liveness(self):
        registry = Mock()
        registry.require_whitelisted.side_effect = ValueError('not whitelisted')
        config = Mock()
        with self.assertRaises(ValueError):
            record_heartbeat('unknown', {}, None, config, Mock(), registry)
        self.assertFalse(config.mock_calls)

    def link(self, values, now='2026-12-01-10:00:00', deadline=None):
        parse = lambda text: datetime.strptime(text, '%Y-%m-%d-%H:%M:%S')
        db = Mock()
        db.hget.return_value = deadline
        cfg = NS(r=db, key_scanner_meta=lambda s:s, MOBILITY_POLL_STALE_SEC=30,
                 MOBILITY_LINK_GRACE_SEC=120)
        util = NS(_hget=lambda key,field,default: values.get(field,default),
                  parse_local_dt=parse, local_ts=lambda:now)
        spec=importlib.util.spec_from_file_location('link_under_test', ROOT/'m8mobility_link.py')
        module=importlib.util.module_from_spec(spec)
        with patch.dict('sys.modules', {'config':cfg, 'utility':util}):
            spec.loader.exec_module(module)
        module.time=NS(time=lambda:parse(now).timestamp())
        return module,db,parse

    def test_heartbeat_keeps_link_fresh_without_fabricating_a_poll(self):
        module,_,_=self.link({'last_poll':'2026-12-01-09:50:00',
                             'last_control_heartbeat':'2026-12-01-09:59:55'})
        self.assertTrue(module.poll_fresh('echo'))
        self.assertEqual(module.disposition('echo','key','hold'), 'ready')

    def test_old_robot_poll_only_still_works(self):
        module,_,_=self.link({'last_poll':'2026-12-01-09:59:55'})
        self.assertTrue(module.poll_fresh('echo'))

    def test_stale_contacts_start_hold_and_late_heartbeat_cannot_revive_expired_hold(self):
        module,db,parse=self.link({'last_poll':'2026-12-01-09:50:00'})
        self.assertEqual(module.disposition('echo','key','hold'), 'wait')
        db.hsetnx.assert_called_once()
        module,db,_=self.link({'last_control_heartbeat':'2026-12-01-09:59:55'},
                             deadline=str(parse('2026-12-01-09:59:50').timestamp()))
        self.assertEqual(module.disposition('echo','key','hold'), 'expired')
        db.hdel.assert_not_called()

    def test_endpoint_is_separate_from_command_poll(self):
        tree=ast.parse((ROOT/'m4Commands.py').read_text())
        fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='control_heartbeat')
        body=ast.unparse(fn)
        self.assertIn('/cmd/heartbeat/{scanner}',body)
        self.assertNotIn('_collect_due_commands',body)
        self.assertNotIn('on_report_received',body)

    def test_real_http_routes_validate_and_never_consume_commands(self):
        # Mount the exact production model/decorated endpoints without importing
        # unrelated NMS schedulers or starting Redis during this isolated test.
        tree=ast.parse((ROOT/'m4Commands.py').read_text())
        nodes=[n for n in tree.body if isinstance(n,(ast.FunctionDef,ast.ClassDef))
               and n.name in ('ControlHeartbeatReq','control_capabilities','control_heartbeat')]
        db=Mock(); registry=Mock()
        def whitelist(scanner):
            if scanner != 'echo': raise HTTPException(403,'not whitelisted')
        registry.require_whitelisted.side_effect=whitelist
        router=APIRouter()
        env=dict(record_heartbeat=record_heartbeat,router=router,BaseModel=BaseModel,Field=Field,Dict=Dict,Any=Any,
                 Request=Request,config=NS(r=db,key_scanner_meta=lambda s:s,KEY_REGISTRY='registry'),
                 utility=NS(local_ts=lambda:'2026-12-01-10:00:00'),m1Registry=registry)
        exec(compile(ast.Module(nodes,[]),'production-heartbeat-routes','exec'),env)
        app=FastAPI();app.include_router(router)
        with TestClient(app) as client:
            self.assertEqual(client.get('/cmd/control-capabilities').json(),
                             {'protocol':'native-control-v1','heartbeat_consumes_commands':False})
            self.assertEqual(client.post('/cmd/heartbeat/echo',json={'status_report':{}}).status_code,200)
            count=db.hset.call_count
            self.assertEqual(client.post('/cmd/heartbeat/unknown',json={}).status_code,403)
            self.assertEqual(client.post('/cmd/heartbeat/echo',json={'status_report':[]}).status_code,422)
            self.assertEqual(db.hset.call_count,count)
        self.assertEqual([c[0] for c in db.method_calls],['hset','sadd'])


if __name__ == '__main__':
    unittest.main()
