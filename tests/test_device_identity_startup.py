"""Exercise the production status POST with a simulated backend, without services."""
import ast
from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
from typing import Any, Dict, List, Tuple
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
import hashlib
from sitemap.CommonCheckers.checker.device_identity import identity_table

tree = ast.parse((ROOT / 'm5Northbound.py').read_text())
node = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == 'StartupIdentity')
exec(compile(ast.Module([node], []), 'm5Northbound.py', 'exec'))
POLICY = ROOT/'sitemap/CommonCheckers/config/script_policy.json'

class StartupTests(unittest.TestCase):
    def setUp(self):
        self.identity = StartupIdentity(POLICY)
        self.sent=[]
        self.reply={'status':'ok'}
        self.failure=None
        self.http_error=False
        self.json_error=False
        def post(*args,**kwargs):
            self.sent.append(deepcopy(kwargs['json']))
            if self.failure:raise self.failure
            def check():
                if self.http_error:raise RuntimeError('HTTP 500')
            def body():
                if self.json_error:raise ValueError('invalid JSON')
                return self.reply
            return SimpleNamespace(raise_for_status=check,json=body)
        redis=SimpleNamespace(set=lambda *a:None,expire=lambda *a:None)
        config=SimpleNamespace(r=redis,KEY_NB_LAST_STATUS_PAYLOAD='debug',NB_DEBUG_TTL_SEC=60,
                               WEB_NMS_STATUS_URL='test',WEB_VERIFY_TLS=True)
        tree=ast.parse((ROOT/'m5Northbound.py').read_text())
        node=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='_post_report_status')
        env=dict(Dict=Dict,Any=Any,List=List,Tuple=Tuple,startup_identity=self.identity,
                 config=config,json=json,requests=SimpleNamespace(post=post),_web_headers=lambda:{})
        exec(compile(ast.Module(body=[node],type_ignores=[]),'m5Northbound.py','exec'),env)
        self.send=env['_post_report_status']

    def ack(self):
        self.reply={'status':'ok','device_identity_ack':self.identity.revision,'commands':[{'target':'test'}]}

    def test_first_report_then_omission_and_commands(self):
        self.ack()
        original={'nms_id':'JT-Office','report_type':'nms_status'}
        ok,_,commands=self.send(original)
        self.assertTrue(ok)
        self.assertEqual(commands,self.reply['commands'])
        self.assertIn('device_identity',self.sent[-1])
        self.assertNotIn('device_identity',original)
        self.send(original)
        self.assertNotIn('device_identity',self.sent[-1])
        self.assertNotIn('device_identity_revision',self.sent[-1])

    def test_network_failure_retries_identical_table(self):
        self.failure=TimeoutError('timeout')
        self.assertFalse(self.send({})[0])
        self.failure=None;self.ack()
        self.assertTrue(self.send({})[0])
        self.assertEqual(self.sent[0],self.sent[1])
        self.send({});self.assertNotIn('device_identity',self.sent[-1])

    def test_missing_wrong_or_rejected_ack_remains_pending(self):
        for response in ({'status':'ok'},{'status':'ok','device_identity_ack':'wrong'},
                         {'status':'error','device_identity_ack':self.identity.revision}):
            self.reply=response;self.send({})
            self.assertFalse(self.identity.acknowledged)
        self.ack();self.send({});self.assertTrue(self.identity.acknowledged)

    def test_http_or_json_failure_does_not_ack(self):
        self.ack()
        self.http_error=True;self.assertFalse(self.send({})[0])
        self.assertFalse(self.identity.acknowledged)
        self.http_error=False;self.json_error=True;self.assertFalse(self.send({})[0])
        self.assertFalse(self.identity.acknowledged)

    def test_restart_sends_again_and_config_frozen_until_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'policy.json';path.write_text(POLICY.read_text())
            first=StartupIdentity(path)
            first.acknowledge({'status':'ok','device_identity_ack':first.revision})
            same=StartupIdentity(path)
            self.assertEqual(first.revision,same.revision)
            self.assertIn('device_identity',same.attach({}))
            changed=json.loads(path.read_text());changed['device_identity']['nms']['90:de:80:2d:56:fe']['label']='New label'
            path.write_text(json.dumps(changed))
            self.assertEqual(same.revision,first.revision)
            restarted=StartupIdentity(path)
            self.assertNotEqual(restarted.revision,first.revision)
            self.assertIn('device_identity',restarted.attach({}))

    def test_payload_cannot_mutate_snapshot(self):
        payload=self.identity.attach({});payload['device_identity']['robots'].clear()
        self.assertEqual(len(self.identity.attach({})['device_identity']['robots']),10)

if __name__=='__main__':unittest.main()
