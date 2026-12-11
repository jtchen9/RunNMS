"""Offline snapshot tests; never import installed config or connect to Redis."""
import ast
import copy
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from tools.battery.nms_battery import BatteryStore
from tools.battery.nms_battery_report import attach_battery_estimates

A, B = 'twin-scout-alpha', 'twin-scout-bravo'
T0, T1 = '2026-12-08-08:00:00', '2026-12-08-09:00:00'

class Step3(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = BatteryStore(Path(self.temp.name) / 'robot_battery.json')
        self.snapshot = {'time_local': T1, 'experiment': {'state': 'running', 'registration_uid': 'current',
                         'end_at': '2026-12-08-12:00:00'},
                         'robots': [{'robot_id': A, 'scan_status': {'scanning': True}}, {'robot_id': B}],
                         'aps': [{'ap_id': 'AP1'}]}

    def test_only_two_public_fields_and_unprovided_reading_hidden(self):
        self.store.begin('current', [A, B], {A: 80}, now=T0)
        attach_battery_estimates(self.snapshot, self.store)
        self.assertEqual(self.snapshot['robots'][0]['battery'],
                         {'estimated_percent': 73.75, 'estimated_remaining_minutes': 708})
        self.assertNotIn('battery', self.snapshot['robots'][1])
        self.assertNotIn('battery', self.snapshot['aps'][0])
        self.assertEqual(self.snapshot['robots'][0]['scan_status'], {'scanning': True})
        json.dumps(self.snapshot, allow_nan=False)

    def test_old_experiment_without_uid_is_unchanged(self):
        self.snapshot['experiment'].pop('registration_uid')
        before = copy.deepcopy(self.snapshot)
        attach_battery_estimates(self.snapshot, self.store)
        self.assertEqual(self.snapshot, before)
        self.assertFalse(self.store.path.exists())

    def test_no_battery_file_is_unchanged(self):
        before = copy.deepcopy(self.snapshot)
        attach_battery_estimates(self.snapshot, self.store)
        self.assertEqual(self.snapshot, before)
        self.assertFalse(self.store.path.exists())

    def test_prior_experiment_cannot_supply_current_readings(self):
        self.store.begin('previous', [A], {A: 80}, now=T0)
        attach_battery_estimates(self.snapshot, self.store)
        self.assertNotIn('battery', self.snapshot['robots'][0])

    def test_completed_deleted_idle_and_expired_hide_battery(self):
        self.store.begin('current', [A], {A: 80}, now=T0)
        for state in ['completed', 'deleted', 'idle', 'wrapping_up']:
            self.snapshot['experiment']['state'] = state
            attach_battery_estimates(self.snapshot, self.store)
            self.assertNotIn('battery', self.snapshot['robots'][0])
        self.snapshot['experiment'].update(state='running', end_at=T0)
        attach_battery_estimates(self.snapshot, self.store)
        self.assertNotIn('battery', self.snapshot['robots'][0])

    def test_preparation_without_end_time_can_show_estimate(self):
        self.store.begin('current', [A], {A: 80}, now=T0)
        self.snapshot['experiment'].update(state='preparing', end_at=None)
        attach_battery_estimates(self.snapshot, self.store)
        self.assertIn('battery', self.snapshot['robots'][0])

    def test_corrupt_storage_does_not_block_status(self):
        self.store.path.write_text('{bad', encoding='utf-8')
        before = copy.deepcopy(self.snapshot)
        with self.assertLogs('tools.battery.nms_battery_report', level='WARNING'):
            attach_battery_estimates(self.snapshot, self.store)
        self.assertEqual(self.snapshot, before)
        self.assertEqual(self.store.path.read_text(encoding='utf-8'), '{bad')

    def test_zero_is_reported_and_snapshot_is_not_updated_later(self):
        self.store.begin('current', [A], {A: 5}, now=T0)
        attach_battery_estimates(self.snapshot, self.store)
        recorded = copy.deepcopy(self.snapshot)
        self.assertEqual(recorded['robots'][0]['battery'],
                         {'estimated_percent': 0, 'estimated_remaining_minutes': 0})
        self.store.update('current', A, 100, reset_baseline=True, now=T1)
        self.assertEqual(recorded, self.snapshot)

    def test_all_estimates_use_one_storage_read(self):
        self.store.begin('current', [A, B], {A: 80, B: 70}, now=T0)
        with patch.object(self.store, '_read', wraps=self.store._read) as read:
            attach_battery_estimates(self.snapshot, self.store)
            self.assertEqual(read.call_count, 1)

    def test_real_northbound_snapshot_builder_includes_battery(self):
        self.store.begin('current', [A], {A: 80}, now=T0)
        source = ast.parse((ROOT / 'm5Northbound.py').read_text(encoding='utf-8-sig'))
        node = next(n for n in source.body if isinstance(n, ast.FunctionDef) and n.name == '_build_status_snapshot')
        node.returns = None
        for arg in node.args.args: arg.annotation = None
        registry = types.SimpleNamespace(smembers=lambda _: [A], hgetall=lambda _: {},
                                         hmget=lambda *args: ['s0idle', T0, ''])
        config = types.SimpleNamespace(r=registry, KEY_REGISTRY='robots', key_scanner_meta=lambda r: r,
                  NMS_LOCATION={}, NMS_ID='DemoRoom', TIME_FMT='%Y-%m-%d-%H:%M:%S')
        env = dict(config=config, utility=types.SimpleNamespace(local_ts=lambda: T1),
                   key_state=lambda r: r, _json_dict_or_empty=lambda x: {},
                   _load_true_location=lambda r: {}, _northbound_lab_id=lambda: 'DemoRoom',
                   _build_experiment_snapshot=lambda stops: self.snapshot['experiment'],
                   _reported_experiment_stop_state=lambda: {'stop': False})
        exec(compile(ast.Module(body=[node], type_ignores=[]), 'm5Northbound.py', 'exec'), env)
        with patch('tools.battery.nms_battery_report.BatteryStore', return_value=self.store):
            result = env['_build_status_snapshot']()
        self.assertEqual(result['robots'][0]['battery']['estimated_percent'], 73.75)
        self.assertEqual(result['schema_version'], 2)
        self.assertEqual(result['nms_status']['experiment_stop_state'], {'stop': False})

if __name__ == '__main__':
    unittest.main(verbosity=2)
