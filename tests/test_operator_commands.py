"""Run from NMS root: python -m unittest discover -s tests -p test_operator_commands.py -v"""
import ast
import copy
from datetime import datetime, timedelta
import json
from pathlib import Path
import sys
from types import SimpleNamespace
from typing import Any, Dict, List, Optional
import unittest
from fastapi import HTTPException
from pydantic import BaseModel, Field

ROOT = Path(__file__).resolve().parents[1]
COMMON = ROOT / 'sitemap' / 'CommonCheckers'
sys.path.insert(0, str(COMMON))
from checker.operator_args import normalize_operator_args
from checker.device_identity import backhaul_macs
from checker.argument_rules import check_command_arguments
from checker.script_model import ScriptRow

POLICY = json.loads((COMMON / 'config/script_policy.json').read_text(encoding='utf-8-sig'))

class Redis:
    def __init__(self): self.writes = []
    def hexists(self, *args): return True
    def xadd(self, key, fields, **kwargs):
        self.writes.append((key, copy.deepcopy(fields))); return '1-0'

class OperatorTests(unittest.TestCase):
    def setUp(self):
        self.redis = Redis()
        # Execute the production queue functions without starting unrelated NMS services.
        names = {'Cmd', '_resolve_ap_sta_alias', '_resolve_operator_args', '_cmd_enqueue_core',
                 '_analyze_csv_rows_for_experiment', '_enqueue_script_or_csv_item'}
        tree = ast.parse((ROOT / 'm4Commands.py').read_text(encoding='utf-8-sig'))
        nodes = [n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.ClassDef)) and n.name in names]
        import re
        self.env = dict(serialized=lambda fn:fn, require_manual_admission=lambda:None, Any=Any, Dict=Dict, List=List, Optional=Optional, BaseModel=BaseModel, Field=Field,
            HTTPException=HTTPException, Path=Path, json=json, sys=sys, re=re, timedelta=timedelta,
            __file__=str(ROOT / 'm4Commands.py'),
            config=SimpleNamespace(r=self.redis, NMS_LAN_SITE='SharedOffice', KEY_WHITELIST_SCANNER_META='white', TIME_FMT='%Y-%m-%d-%H:%M:%S', key_cmd_stream=lambda x:'cmd:'+x),
            m1Registry=SimpleNamespace(require_whitelisted=lambda x:None),
            utility=SimpleNamespace(local_ts=lambda:'2026-11-19-12:00:00'),
            _session_id_to_redis=lambda x:x or '')
        exec(compile(ast.Module(body=nodes, type_ignores=[]), 'm4Commands.py', 'exec'), self.env)

    def manual(self, action, args, scanner='AP5', text=False):
        cmd = self.env['Cmd'](category='system' if action=='system.shutdown' else 'ap', action=action,
            **({'args_json_text':json.dumps(args)} if text else {'args':args}))
        return self.env['_cmd_enqueue_core'](scanner, cmd)

    def test_radio_workbook_and_registration_agree(self):
        import csv
        import tempfile
        from unittest.mock import patch
        from checker.registration_csv import CSV_COLUMNS
        from sitemap.DemoRoom.script_authoring.autolab_xlsm_run_checker import _run_checker
        from tools.preparation import nms_preparation_registration as registration

        cfg = self.env['config']
        cfg.key_scanner_meta = lambda scanner: scanner
        self.redis.hgetall = lambda key: {'device_type': 'ap'}
        valid = dict(band='5G', txpower=20)
        robot = 'twin-scout-foxtrot'
        cases = [(dict(band=band, txpower=p, **peer), True)
                 for band in ('2.4G', '5G', '6G') for p in (1, 20, 30, 'auto')
                 for peer in ({}, {'sta': robot})]
        cases += [(args, False) for args in (
            {'band':'5G'}, {'txpower':20}, dict(valid, band='7G'),
            dict(valid, sta_mac='20:bd:1d:d9:4f:72'), dict(valid, sta='20:bd:1d:d9:4f:72'),
            dict(valid, sta='unknown'), dict(valid, sta=''), dict(valid, sta=None),
            dict(valid, txpower=0), dict(valid, txpower=-1), dict(valid, txpower=31), dict(valid, txpower=True),
            dict(valid, txpower=1.5), dict(valid, txpower='20'), dict(valid, txpower='AUTO'))]
        cases = [('ap.txpower.set', args, ok) for args, ok in cases]
        channel = dict(band='5G', channel=149, bandwidth=40)
        cases += [('ap.channel.set', dict(band=b, channel=p, bandwidth=w), True)
                  for b, p, w in [('2.4G', 1, 20), ('5G', 149, 80), ('5G', 149, 40),
                                  ('5G', 36, 80), ('6G', 33, 320)]]
        cases += [('ap.channel.set', args, False) for args in (
            {'band':'5G', 'channel':149}, dict(channel, band='5GHz'),
            dict(channel, channel=37), dict(channel, channel='149'),
            dict(channel, channel=True), dict(channel, bandwidth=320),
            dict(channel, bandwidth='40MHz'), dict(channel, sta=robot),
            dict(channel, band='2.4G', channel=1, bandwidth=80),
            dict(channel, band='6G', channel=233, bandwidth=40))]
        for band in ('2.4G', '5G', '6G'):
            cases.append(('ap.qos.get', dict(band=band), True))
            for enabled in (True, False):
                cases.append(('ap.radio.set', dict(band=band, enabled=enabled), True))
        for action in ('ap.qos.get', 'ap.radio.set'):
            extra = {} if action == 'ap.qos.get' else dict(enabled=True)
            for args in (extra, dict(extra, band='5GHz'), dict(extra, band='5G', sta=robot)):
                cases.append((action, args, False))
        cases += [('ap.qos.get', dict(band='6G', enabled=False), False),
                  ('ap.radio.set', dict(band='6G'), False)]
        cases += [('ap.radio.set', dict(band='5G', enabled=v), False)
                  for v in (0, 1, None, 'false', 'TRUE', [], {})]
        with tempfile.TemporaryDirectory() as folder, patch.dict(sys.modules, {
                'config': cfg, 'm1Registry': self.env['m1Registry']}), patch.object(sys, 'path', sys.path[:]):
            source = Path(folder) / 'CommandSheet.csv'
            options = SimpleNamespace(common_dir=COMMON, site_dir=ROOT/'sitemap'/'DemoRoom',
                script_csv=source, report_json=Path(folder)/'report.json', feedback_csv=None,
                normalized_script_csv=Path(folder)/'normalized.csv')
            for action, args, expected in cases:
                with self.subTest(action=action, args=args):
                    with source.open('w', newline='', encoding='utf-8') as f:
                        writer = csv.writer(f)
                        writer.writerow(CSV_COLUMNS)
                        writer.writerow(['AP2', 0, 'ap', action, json.dumps(args)] + ['']*5)
                    raw = source.read_bytes()
                    rc, offline = _run_checker(options)
                    self.assertEqual(rc == 0, expected, offline)
                    try:
                        _, online = registration.validate(raw, None, ROOT, 'SharedOffice')
                    except registration.HTTPException as exc:
                        self.assertEqual(exc.status_code, 422)
                        online = exc.detail['public_validation']
                    self.assertEqual(online['ok'], expected, online)
                    if not expected:
                        self.assertEqual(offline['issues'], online['issues'])
        self.assertEqual(self.redis.writes, [])

    def test_band_commands_manual(self):
        for action, args in [('ap.radio.set', dict(band='6G', enabled=False)),
                             ('ap.qos.get', dict(band='5G'))]:
            for text in (True, False):
                self.manual(action, args, 'AP3', text)
                key, fields = self.redis.writes[-1]
                self.assertEqual((key, fields['action']), ('cmd:AP3', action))
                self.assertEqual(json.loads(fields['args_json']), args)
                with self.assertRaises(HTTPException):
                    self.manual(action, args, 'twin-scout-alpha', text)
                with self.assertRaises(HTTPException):
                    self.manual(action, dict(args, enabled='false'), 'AP3', text)
                with self.assertRaises(HTTPException):
                    self.env['_cmd_enqueue_core']('AP3', self.env['Cmd'](
                        category='sta', action=action, args=args))
        self.assertEqual(len(self.redis.writes), 4)

    def test_radio_manual_validation(self):
        args = dict(band='5G', channel=149, bandwidth=40)
        for text in (False, True):
            self.manual('ap.channel.set', args, 'AP2', text)
            self.assertEqual(json.loads(self.redis.writes[-1][1]['args_json']), args)
            with self.assertRaises(HTTPException):
                self.manual('ap.channel.set', args, 'twin-scout-alpha', text)
            with self.assertRaises(HTTPException):
                self.manual('ap.channel.set', dict(args, bandwidth=41), 'AP2', text)
            with self.assertRaises(HTTPException):
                self.manual('ap.txpower.set', dict(band='5G', txpower=0), 'AP2', text)
        self.assertEqual(len(self.redis.writes), 2)

    def test_txpower_manual(self):
        for power in (1, 20, 30, 'auto'):
            for text in (False, True):
                args = dict(band='5G', txpower=power)
                self.manual('ap.txpower.set', args, 'AP2', text)
                self.assertEqual(json.loads(self.redis.writes[-1][1]['args_json']), args)
                self.manual('ap.txpower.set', dict(args, sta='twin-scout-foxtrot'), 'AP2', text)
                self.assertEqual(json.loads(self.redis.writes[-1][1]['args_json']),
                                 dict(args, sta_mac='20:bd:1d:d9:4f:72'))

    def test_txpower_reject_without_writes(self):
        for peer in ({'sta_mac':'20:bd:1d:d9:4f:72'}, {'sta':''}, {'sta':'unknown'}, {'sta':None}):
            with self.assertRaises(HTTPException):
                self.manual('ap.txpower.set', dict(peer, band='5G', txpower=20))
        with self.assertRaises(HTTPException):
            self.manual('ap.txpower.set', dict(band='5G', txpower=20), 'twin-scout-alpha')
        self.assertEqual(self.redis.writes, [])

    def test_radio_commands_csv_to_ap_queue(self):
        import csv
        import io
        from unittest.mock import patch
        from checker.registration_csv import CSV_COLUMNS, parse_registration_csv
        from tools.preparation.nms_preparation_registration import compile_operations

        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(CSV_COLUMNS)
        expected = []
        for peer in (False, True):
            for value in (20, 'auto'):
                args = dict(band='5G', txpower=value)
                if peer:
                    args['sta'] = 'twin-scout-foxtrot'
                writer.writerow(['AP2', 30 * len(expected), 'ap', 'ap.txpower.set',
                                 json.dumps(args)] + [''] * 5)
                expected.append(dict(band='5G', txpower=value,
                                     **({'sta_mac':'20:bd:1d:d9:4f:72'} if peer else {})))
        channel = dict(band='5G', channel=149, bandwidth=40)
        writer.writerow(['AP2', 120, 'ap', 'ap.channel.set', json.dumps(channel)] + ['']*5)
        expected.append(channel)
        actions = ['ap.txpower.set'] * 4 + ['ap.channel.set']
        for action, args in [('ap.qos.get', dict(band='6G')),
                             ('ap.radio.set', dict(band='6G', enabled=False)),
                             ('ap.radio.set', dict(band='6G', enabled=True))]:
            writer.writerow(['AP2', 60 * len(expected), 'ap', action, json.dumps(args)] + ['']*5)
            actions.append(action)
            expected.append(args)
        manifest = parse_registration_csv(buf.getvalue().encode())
        for cmd in manifest['commands']:
            row = ScriptRow(**{k: cmd[k] for k in ScriptRow.__annotations__})
            self.assertEqual(check_command_arguments([row], POLICY), [])
        identity = dict(lab_id='SharedOffice', experiment_id='Power', session_id='1', registration_uid='abc')
        with patch.dict(sys.modules, dict(config=self.env['config'], utility=self.env['utility'],
                                          m4Commands=SimpleNamespace(**self.env))):
            ops = compile_operations(manifest, datetime(2026,12,28,10), identity)
        self.assertEqual(len(ops), len(expected))
        for (op, key, fields), want, action in zip(ops, expected, actions):
            self.assertEqual((op,key,fields['action']), ('xadd','cmd:AP2',action))
            self.assertEqual(json.loads(fields['args_json']), dict(want, _experiment=identity))

    def test_all_18_mappings_and_case(self):
        for ap, bands in backhaul_macs(POLICY).items():
            for band, mac in bands.items():
                scanner='AP2' if ap=='AP1' else 'AP1'
                args={'target_ap':ap.lower(), 'band':' '+band.lower()+' '}
                self.assertEqual(normalize_operator_args(scanner,'ap.backhaul.steer',args,POLICY),{'backhaul_mac':mac})
                self.assertNotIn('backhaul_mac',args)

    def test_manual_dict_and_json_text(self):
        for text in (False, True):
            self.manual('ap.backhaul.steer',{'target_ap':'AP1','band':'6G'},text=text)
            self.assertEqual(json.loads(self.redis.writes[-1][1]['args_json']),{'backhaul_mac':'ac:91:9b:ff:f8:c0'})

    def test_direct_mac_compatibility(self):
        self.manual('ap.backhaul.steer',{'backhaul_mac':'AC:91:9B:FF:F8:C0'})
        self.assertEqual(json.loads(self.redis.writes[-1][1]['args_json'])['backhaul_mac'],'ac:91:9b:ff:f8:c0')

    def test_rejected_before_queue_write(self):
        cases=[{}, {'target_ap':'AP1'}, {'target_ap':'AP9','band':'6G'}, {'target_ap':'AP1','band':'7G'},
               {'target_ap':'AP5','band':'6G'}, {'backhaul_mac':'b8:82:f2:45:f3:a8'},
               {'target_ap':'AP1','band':'6G','backhaul_mac':'ac:91:9b:ff:f8:c0'},
               {'backhaul_mac':'bad'}, {'target_ap':1,'band':'6G'}, {'target_ap':'AP1','band':'6G','typo':1}]
        for args in cases:
            with self.subTest(args=args):
                with self.assertRaises(HTTPException) as ctx:self.manual('ap.backhaul.steer',args)
                self.assertEqual(ctx.exception.status_code,400)
        self.assertEqual(self.redis.writes,[])

    def test_csv_analyze_and_delivery_metadata(self):
        row={'scanner':'AP5','t_offset_sec':'20','category':'ap','action':'ap.backhaul.steer','args_json':'{"target_ap":"AP6","band":"6G"}'}
        analysis=self.env['_analyze_csv_rows_for_experiment']([row],t0_dt=datetime(2026,11,19,12))
        self.assertEqual(self.redis.writes,[])
        item=analysis['accepted_items'][0]
        self.env['_enqueue_script_or_csv_item'](scanner=item['scanner'],category=item['category'],action=item['action'],execute_at=item['execute_at'],args=item['args'],lab_id='DemoRoom',experiment_id='Test',session_id=None)
        fields=self.redis.writes[-1][1];args=json.loads(fields['args_json'])
        self.assertEqual(args['backhaul_mac'],'b8:82:f2:45:f5:b8')
        self.assertEqual(args['_experiment']['experiment_id'],'Test')
        self.assertNotIn('target_ap',args)

    def test_csv_bad_mapping_no_mutation(self):
        rows=[dict(scanner='AP5', t_offset_sec='0', category='ap',action='ap.traffic.enable',args_json='{}'),
              dict(scanner='AP5',t_offset_sec='20',category='ap',action='ap.backhaul.steer',args_json='{"target_ap":"AP9","band":"6G"}')]
        with self.assertRaises(HTTPException):self.env['_analyze_csv_rows_for_experiment'](rows,t0_dt=datetime(2026,11,19,12))
        self.assertEqual(self.redis.writes,[])

    def test_shutdown_default_and_explicit(self):
        for args, expected in [({},60),({'time_to_wait':600},600)]:
            self.manual('system.shutdown',args,scanner='twin-scout-echo')
            self.assertEqual(json.loads(self.redis.writes[-1][1]['args_json'])['time_to_wait'],expected)

    def test_shutdown_bad_values(self):
        for wait in (True,False,0,-1,1.5,'600',None):
            with self.subTest(wait=wait):
                with self.assertRaises(HTTPException):self.manual('system.shutdown',{'time_to_wait':wait},scanner='twin-scout-echo')
        self.assertEqual(self.redis.writes,[])

    def test_shared_checker_contract(self):
        for category, action, args, valid in [
            ('ap','ap.backhaul.steer',{'target_ap':'ap1','band':'6g'},True),
            ('ap','ap.backhaul.steer',{'backhaul_mac':'ac:91:9b:ff:f8:c0'},True),
            ('ap','ap.backhaul.steer',{'target_ap':'AP5','band':'6G'},False),
            ('ap','ap.backhaul.steer',{'target_ap':'AP1'},False),
            ('sta','sta.shutdown',{},True),
            ('sta','sta.shutdown',{'time_to_wait':600},True),
            ('sta','sta.shutdown',{'time_to_wait':True},False)]:
            row=ScriptRow(2,'AP5' if category=='ap' else 'twin-scout-echo',0,category,action,args)
            self.assertEqual(not check_command_arguments([row],POLICY),valid)

if __name__=='__main__': unittest.main()
