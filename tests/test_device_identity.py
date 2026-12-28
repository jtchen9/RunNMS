"""Task 1: identity validation and production command resolution without services."""
import ast
import copy
import json
from pathlib import Path
import re
import sys
from typing import Any
import unittest

ROOT = Path(__file__).resolve().parents[1]
COMMON = ROOT / 'sitemap/CommonCheckers'
sys.path.insert(0, str(COMMON))
from checker.device_identity import identity_table, payload_macs, backhaul_macs
from checker.operator_args import normalize_operator_args
from checker.argument_rules import check_command_arguments
from checker.script_model import ScriptRow
POLICY = json.loads((COMMON / 'config/script_policy.json').read_text())

class HTTPException(Exception):
    def __init__(self, status_code, detail):
        self.status_code, self.detail = status_code, detail

class IdentityTests(unittest.TestCase):
    def test_complete_roster(self):
        t = identity_table(POLICY)
        self.assertEqual(len(t['robots']), 10)
        self.assertEqual(len(t['aps']), 6)
        self.assertEqual(len(t['nms']), 4)
        self.assertNotIn('sta_mac_by_name', POLICY)
        self.assertNotIn('backhaul_mac_by_ap_band', POLICY)

    def test_all_backhaul_targets_and_self_rejection(self):
        for ap, bands in backhaul_macs(POLICY).items():
            for band, address in bands.items():
                scanner = 'AP2' if ap == 'AP1' else 'AP1'
                args = {'target_ap':ap.lower(), 'band':' '+band.lower()+' '}
                self.assertEqual(normalize_operator_args(scanner, 'ap.backhaul.steer', args, POLICY), {'backhaul_mac':address})
                self.assertNotIn('backhaul_mac', args)
                for own in (args, {'backhaul_mac':address}):
                    with self.assertRaises(ValueError):
                        normalize_operator_args(ap, 'ap.backhaul.steer', own, POLICY)

    def test_runtime_robot_resolution(self):
        tree = ast.parse((ROOT / 'm4Commands.py').read_text())
        node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_resolve_ap_sta_alias')
        env = dict(Any=Any, Path=Path, json=json, sys=sys, re=re, HTTPException=HTTPException, __file__=str(ROOT/'m4Commands.py'))
        exec(compile(ast.Module(body=[node],type_ignores=[]), 'm4Commands.py', 'exec'), env)
        resolve = env['_resolve_ap_sta_alias']
        for name, address in payload_macs(POLICY).items():
            args = {'sta': ' '+name.upper()+' '}
            self.assertEqual(resolve('ap.sta.disassociate', args), {'sta_mac':address})
            native = POLICY['device_identity']['robots'][name]['interfaces']['control']['mac']
            with self.assertRaises(HTTPException):
                resolve('ap.sta.disassociate', {'sta':name, 'sta_mac':native})
            args.update(band='5G', txpower='auto')
            self.assertEqual(normalize_operator_args('AP2', 'ap.txpower.set', args, POLICY),
                             {'band':'5G', 'txpower':'auto', 'sta_mac':address})
            self.assertIn('sta', args)
        with self.assertRaises(HTTPException):resolve('ap.sta.disassociate',{'sta':'unknown'})
        direct = {'sta_mac':'aa:bb:cc:dd:ee:ff'}
        self.assertEqual(resolve('ap.sta.disassociate',direct),direct)

    def test_checker_aliases(self):
        for name in payload_macs(POLICY):
            row = ScriptRow(2,'AP1',0,'ap','ap.sta.disassociate',{'sta':name,'time_period':30})
            self.assertEqual(check_command_arguments([row],POLICY),[])
        row = ScriptRow(2,'AP1',0,'ap','ap.sta.disassociate',{'sta':'unknown','time_period':30})
        self.assertIn('COMMAND_STA_UNKNOWN',[x['code'] for x in check_command_arguments([row],POLICY)])

    def test_missing_malformed_and_duplicate(self):
        for problem in ('missing','malformed','duplicate'):
            policy=copy.deepcopy(POLICY)
            interfaces=policy['device_identity']['robots']['twin-scout-alpha']['interfaces']
            if problem=='missing':del interfaces['control']
            elif problem=='malformed':interfaces['payload']['mac']='invalid'
            else:interfaces['payload']['mac']=interfaces['control']['mac']
            with self.subTest(problem=problem),self.assertRaises(ValueError):identity_table(policy)

    def test_single_edit_changes_both_consumers(self):
        policy=copy.deepcopy(POLICY)
        address='02:00:00:00:00:01'
        policy['device_identity']['aps']['AP1']['backhaul']['6G']=address
        self.assertEqual(backhaul_macs(policy)['AP1']['6G'],address)
        self.assertEqual(normalize_operator_args('AP2','ap.backhaul.steer',{'target_ap':'AP1','band':'6G'},policy)['backhaul_mac'],address)
        address='02:00:00:00:00:02'
        policy['device_identity']['robots']['twin-scout-alpha']['interfaces']['payload']['mac']=address
        self.assertEqual(payload_macs(policy)['twin-scout-alpha'],address)

if __name__ == '__main__':unittest.main()
