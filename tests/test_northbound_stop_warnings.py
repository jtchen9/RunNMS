"""Pure reporting regressions: no Redis, services, or virtual environment.
Run: python -m unittest discover -s tests -p test_northbound_stop_warnings.py
"""
import ast
from datetime import datetime
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import patch


def functions(*names):
    source = Path(__file__).resolve().parents[1] / 'm5Northbound.py'
    tree = ast.parse(source.read_text(encoding='utf-8-sig'))
    body = [ast.ImportFrom(module='__future__', names=[ast.alias(name='annotations')], level=0)]
    body += [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names]
    ns = {}
    exec(compile(ast.fix_missing_locations(ast.Module(body=body, type_ignores=[])), str(source), 'exec'), ns)
    return ns


class StopWarnings(unittest.TestCase):
    def collected(self, state='s7stopped', flag='false', resident=True, reason=''):
        ns = functions('_build_status_snapshot')
        redis = SimpleNamespace(smembers=lambda key: ['twin-scout-foxtrot'],
            hgetall=lambda key: {},
            hmget=lambda key, fields: [dict(state=state, state_updated_at='2026-12-17-08:41:16',
                stop_reason=reason, stop_experiment=flag).get(f) for f in fields])
        ns.update(config=SimpleNamespace(r=redis, KEY_REGISTRY='registry',
            key_scanner_meta=lambda robot: robot, is_site_resident=lambda robot: resident,
            NMS_LOCATION={}, NMS_ID='SharedOffice', TIME_FMT='unused'),
            utility=SimpleNamespace(local_ts=lambda: '2026-12-17-15:11:54'),
            key_state=lambda robot: robot, _json_dict_or_empty=lambda raw: {},
            _reported_robot_location=lambda *args: {}, _northbound_lab_id=lambda: 'SharedOffice',
            _reported_experiment_stop_state=lambda: {'stop': False},
            _build_experiment_snapshot=lambda stops: {'mobility_stops': stops})
        battery = ModuleType('tools.battery.nms_battery_report')
        battery.attach_battery_estimates = lambda snapshot: None
        with patch.dict(sys.modules, {battery.__name__: battery}):
            return ns['_build_status_snapshot']()['experiment']['mobility_stops']

    def test_nonmobility_registration_is_not_failure(self):
        self.assertEqual(self.collected(), [])

    def test_missing_stop_flag_is_not_confirmed_failure(self):
        self.assertEqual(self.collected(flag=None), [])

    def test_real_resident_stop_keeps_reason(self):
        self.assertEqual(self.collected(flag='true', reason='collision'),
            [('twin-scout-foxtrot', '2026-12-17-08:41:16', 'collision')])

    def test_nonresident_stop_is_excluded(self):
        self.assertEqual(self.collected(flag='true', resident=False), [])

    def test_nonstopped_robot_is_excluded(self):
        self.assertEqual(self.collected(state='s0idle', flag='true'), [])

    def snapshot(self, time):
        ns = functions('_build_experiment_snapshot')
        parse = lambda s: datetime.strptime(s, '%Y-%m-%d-%H:%M:%S')
        record = dict(experiment_id='previous-run', registered_at='2026-12-17-08:00:00',
            _start_dt=parse('2026-12-17-09:00:00'), _end_dt=parse('2026-12-17-09:20:00'),
            _wrapup_until_dt=parse('2026-12-17-09:22:00'))
        ns.update(config=SimpleNamespace(KEY_EXPERIMENT_REGISTRY='experiments',
            r=SimpleNamespace(xrange=lambda *args, **kwargs: [('1-0', record)])),
            utility=SimpleNamespace(local_ts=lambda: time, parse_local_dt=parse),
            _experiment_record_from_stream_row=lambda xid, fields: dict(fields),
            _empty_experiment_snapshot=lambda **kwargs: kwargs,
            _public_experiment_snapshot=lambda rec, **kwargs: dict(rec, **kwargs))
        prep = ModuleType('tools.preparation.nms_preparation_runtime')
        prep.current_snapshot = lambda stops: None
        with patch.dict(sys.modules, {prep.__name__: prep}):
            return ns['_build_experiment_snapshot']([
                ('twin-scout-foxtrot', '2026-12-17-09:10:00', 'collision')])

    def test_idle_does_not_attach_old_failure(self):
        result = self.snapshot('2026-12-17-15:00:00')
        self.assertEqual(result['state'], 'idle')
        self.assertNotIn('mobility_stops', result)
        self.assertGreater(result['idle_duration_sec'], 0)

    def test_running_keeps_real_failure(self):
        result = self.snapshot('2026-12-17-09:15:00')
        self.assertEqual(result['state'], 'running')
        self.assertEqual(result['mobility_stops'][0]['reason'], 'collision')

    def test_wrapping_keeps_real_failure(self):
        result = self.snapshot('2026-12-17-09:21:00')
        self.assertEqual(result['state'], 'wrapping_up')
        self.assertEqual(result['mobility_stops'][0]['reason'], 'collision')


if __name__ == '__main__':
    unittest.main()
