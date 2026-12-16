"""Offline tests: python tests/test_multisite_readiness.py. No Redis/venv."""
import ast
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'sitemap/CommonCheckers'))
from checker.operator_args import normalize_operator_args


def extract(path, name, env):
    node = next(n for n in ast.parse(path.read_text(encoding='utf-8-sig')).body
                if isinstance(n, ast.FunctionDef) and n.name == name)
    node.decorator_list = []
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), 'exec'), env)
    return env[name]


class HttpError(Exception):
    def __init__(self, status_code, detail):
        self.status_code = status_code
        super().__init__(detail)


class ReadinessTests(unittest.TestCase):
    def test_all_aps_can_be_selected_at_every_site(self):
        policy = json.loads((ROOT / 'sitemap/CommonCheckers/config/script_policy.json').read_text())
        for site, local in policy['sta_association_sites'].items():
            self.assertNotIn('aps', local)
            for ap in ('AP1', 'AP2', 'AP3', 'AP4', 'AP5', 'AP6'):
                for band in ('2.4G', '5G', '6G'):
                    result = normalize_operator_args('twin-scout-julia', 'sta.ap.associate',
                        dict(target_ap=ap, band=band), policy, site_id=site)
                    self.assertEqual(result['profile_uuid'], local['profile_uuid'])
                    self.assertEqual(result['bssid'], policy['device_identity']['aps'][ap]['fronthaul'][band])
        with self.assertRaises(ValueError):
            normalize_operator_args('twin-scout-alpha','sta.ap.associate',
                dict(target_ap='AP99',band='6G'),policy,site_id='TinyHome')

    def test_health_advertises_the_physical_site_policy(self):
        for site, required in [('DemoRoom', True), ('TinyHome', False), ('SharedOffice', False)]:
            cfg = SimpleNamespace(NMS_LAN_SITE=site, site_location_required=lambda:required,
                r=Mock(), UPLOAD_ENABLED=True, WEB_NMS_UPLOAD_URL='set', WEB_NMS_STATUS_URL='set', TIME_FMT='fmt')
            health = extract(ROOT/'m0Health.py','health',dict(config=cfg,Dict=dict,Any=object,
                utility=SimpleNamespace(local_ts=lambda:'now')))
            result=health()
            self.assertEqual(result['site_id'],site)
            self.assertIs(result['registration']['location_required'],required)

    def test_manual_mobility_rejected_before_queue_write(self):
        for site in ('TinyHome', 'SharedOffice'):
            cfg=SimpleNamespace(NMS_LAN_SITE=site,site_location_required=lambda:False,r=Mock())
            env=dict(config=cfg,Dict=dict,Any=object,json=json,HTTPException=HttpError,
                     require_manual_admission=Mock(),m1Registry=SimpleNamespace(require_whitelisted=Mock()),
                     utility=SimpleNamespace(local_ts=lambda:'now'))
            enqueue=extract(ROOT/'m4Commands.py','_cmd_enqueue_core',env)
            for category,action in [('mobility','mobility.move'),('system','mobility.report.location')]:
                cmd=SimpleNamespace(category=category,action=action,execute_at='',args_json_text=None,args={})
                with self.assertRaises(HttpError) as ctx: enqueue('twin-scout-alpha',cmd)
                self.assertEqual(ctx.exception.status_code,409)
            cfg.r.xadd.assert_not_called()

    def test_disabled_mobility_entrypoints_do_not_touch_device_state(self):
        for site in ('TinyHome','SharedOffice'):
            cfg=SimpleNamespace(NMS_LAN_SITE=site,site_location_required=lambda:False)
            for name in ('manual_resume','on_command_issued'):
                fn=extract(ROOT/'m8mobility.py',name,dict(config=cfg,Dict=dict,Any=object))
                args=('twin-scout-alpha',) if name=='manual_resume' else ('twin-scout-alpha','mobility.move',{})
                self.assertEqual(fn(*args)['status'],'blocked')


if __name__ == '__main__':
    unittest.main(verbosity=2)
