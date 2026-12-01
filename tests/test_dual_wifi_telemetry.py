"""Exercise production poll/heartbeat storage and northbound serialization."""
import ast
import json
from pathlib import Path
from types import SimpleNamespace as NS
from typing import Any, Dict, List, Optional
import unittest
from unittest.mock import Mock, patch

from nms_control_heartbeat import record_heartbeat

ROOT = Path(__file__).resolve().parents[1]
INVENTORY = {
    'control': {'iface': 'wlan0', 'iface_mac': '2c:cf:67:3f:91:31', 'connected': True},
    'payload': {'iface': 'wlP1p1s0', 'iface_mac': '20:bd:1d:d9:40:81', 'connected': False},
}


def load(filename, names, env):
    nodes = [node for node in ast.parse((ROOT / filename).read_text()).body
             if isinstance(node, ast.FunctionDef) and node.name in names]
    assert len(nodes) == len(names)
    for node in nodes:
        node.decorator_list = []
    exec(compile(ast.Module(nodes, []), filename, 'exec'), env)


class TelemetryTests(unittest.TestCase):
    def setUp(self):
        self.meta = {}
        self.db = Mock()
        self.db.hset.side_effect = lambda key, mapping: self.meta.update(mapping)
        self.db.hgetall.side_effect = lambda key: dict(self.meta)
        self.db.smembers.return_value = {'echo'}
        self.db.hmget.return_value = [None, None, None]
        self.cfg = NS(r=self.db, KEY_REGISTRY='registry', key_scanner_meta=lambda s: 'meta:' + s,
                      CMD_EXPIRE_SEC=30, TIME_FMT='%Y-%m-%d-%H:%M:%S',
                      NMS_LOCATION={}, NMS_ID='JT-Office')
        self.util = NS(local_ts=lambda: '2026-12-01-12:00:00')
        self.registry = Mock()
        self.env = dict(Any=Any, Dict=Dict, List=List, Optional=Optional, json=json,
                        CmdPollReq=Any, Request=Any, config=self.cfg, utility=self.util,
                        m1Registry=self.registry,
                        _collect_due_commands=lambda **kw: {'commands': [], 'skipped': []},
                        key_state=lambda s: s, _load_true_location=lambda s: {},
                        _northbound_lab_id=lambda: 'Office',
                        _build_experiment_snapshot=lambda stops: {},
                        _reported_experiment_stop_state=lambda: None)
        load('m4Commands.py', {'cmd_poll'}, self.env)
        load('m5Northbound.py', {'_build_status_snapshot', '_json_dict_or_empty'}, self.env)

    def report(self, path, status):
        if path == 'heartbeat':
            record_heartbeat('echo', status, '192.168.11.175', self.cfg, self.util, self.registry)
        else:
            req = NS(limit=20, av_streaming=None, av_detail=None, boot_id=None,
                     status_report=status, mobility_report=None, traffic_records=[])
            with patch.dict('sys.modules', {'m7TrafficRemote': NS(ingest_records=lambda *a: ([], []))}):
                self.env['cmd_poll']('echo', req, NS(client=NS(host='192.168.11.175')))

    def inventory(self):
        return self.env['_build_status_snapshot']()['robots'][0]['wifi_interfaces']

    def test_poll_and_busy_heartbeat_round_trip_both_radios(self):
        for path in ('poll', 'heartbeat'):
            with self.subTest(path=path):
                self.meta.clear()
                self.report(path, {'wifi_interfaces': INVENTORY, 'wifi_status': INVENTORY['control']})
                self.assertEqual(self.inventory(), INVENTORY)
                self.assertEqual(json.loads(self.meta['wifi_status_json']), INVENTORY['control'])

    def test_old_agent_report_clears_inventory_without_stale_radio_identity(self):
        for path in ('poll', 'heartbeat'):
            with self.subTest(path=path):
                self.report(path, {'wifi_interfaces': INVENTORY})
                self.report(path, {'wifi_status': INVENTORY['control']})
                self.assertEqual(self.inventory(), {})

    def test_liveness_only_does_not_erase_last_report(self):
        for path in ('poll', 'heartbeat'):
            with self.subTest(path=path):
                self.report(path, {'wifi_interfaces': INVENTORY})
                self.report(path, {})
                self.assertEqual(self.inventory(), INVENTORY)

    def test_malformed_inventory_does_not_break_snapshot(self):
        for path in ('poll', 'heartbeat'):
            self.report(path, {'wifi_interfaces': ['invalid']})
            self.assertEqual(self.inventory(), {})
        self.meta['wifi_interfaces_json'] = 'invalid json'
        self.assertEqual(self.inventory(), {})


if __name__ == '__main__':
    unittest.main()
