"""Exercise the production batch selector/deletion with a fragmented Redis queue."""
import ast
import copy
import json
from pathlib import Path
from types import SimpleNamespace as NS
from typing import Any, Dict, List
import unittest
from unittest.mock import Mock

import fakeredis


class ScanDrainTests(unittest.TestCase):
    def setUp(self):
        self.db = fakeredis.FakeRedis(decode_responses=True)
        self.cfg = NS(r=self.db, KEY_PREFIX='nms:', KEY_REGISTRY='registry',
                      NMS_ID='Office', TIME_FMT='fmt', UPLOAD_BATCH_MAX_BYTES=100000,
                      KEY_NB_LAST_UPLOAD='last-upload', KEY_NB_LAST_RESULT='last-result',
                      SCAN_UPLOAD_MAX_POSTS_PER_CYCLE=40,
                      SCAN_UPLOAD_MAX_SECONDS_PER_CYCLE=40)
        self.db.sadd('registry', 'echo')
        self.sent = []
        self.fail_on = None
        self.clock = 0
        self.per_post_seconds = 0
        def post(items, **kwargs):
            self.sent.append(copy.deepcopy(items))
            self.clock += self.per_post_seconds
            if len(self.sent) == self.fail_on:
                return False, 'backend unavailable; retained', 0, 0
            return True, 'ok', len(items), 0
        self.env = dict(config=self.cfg, json=json, Dict=Dict, List=List, Any=Any,
                        utility=NS(local_ts=lambda:'now', _json_bytes=lambda x:len(json.dumps(x).encode()),
                                   _safe_parse_entries_list=json.loads),
                        time=NS(monotonic=lambda:self.clock),
                        _build_experiment_snapshot=lambda:{}, _northbound_lab_id=lambda:'Office',
                        _post_upload_scan_batch=post,
                        _collect_iperf3_sessions_for_upload=lambda **kw:([],[],0),
                        _upload_ap_reports_once=Mock(return_value={}))
        source = Path(__file__).resolve().parents[1] / 'm5Northbound.py'
        names = {'_northbound_upload_scans_once', '_northbound_upload_scans_bounded',
                 '_northbound_upload_once', 'scan_upload_status'}
        nodes = [n for n in ast.parse(source.read_text()).body
                 if isinstance(n, ast.FunctionDef) and n.name in names]
        for node in nodes:
            node.decorator_list = []
        exec(compile(ast.Module(nodes, []), str(source), 'exec'), self.env)

    def seed(self, count=9):
        # Three reports, each with three ~70 KB parts: only one fits in each POST.
        for index in range(count):
            item = {'scanner':'echo', 'time':'now', 'entries':[{'raw':'x'*70000}],
                    'monitor_report':{'report_id':str(index // 3), 'part':index % 3 + 1, 'parts':3}}
            self.db.xadd('uplink:echo', {'payload_text':json.dumps({'schema':'ax210-minute-report-1', 'item':item})})
        self.cfg.key_uplink_stream = lambda robot:'uplink:'+robot

    def drain(self):
        return self.env['_northbound_upload_scans_bounded']()

    def test_nine_parts_drain_in_one_cycle_with_size_limit_preserved(self):
        self.seed()
        result = self.drain()
        self.assertEqual(result['deleted'], 9)
        self.assertEqual(result['accepted'], 9)
        self.assertEqual(result['stop_reason'], 'empty')
        self.assertEqual(self.db.xlen('uplink:echo'), 0)
        parts = [item for batch in self.sent for item in batch]
        self.assertEqual([(p['monitor_report']['report_id'], p['monitor_report']['part']) for p in parts],
                         [(str(i//3), i%3+1) for i in range(9)])
        self.assertTrue(all(len(json.dumps(batch).encode()) < 100000 for batch in self.sent))
        self.assertEqual(self.env['scan_upload_status'](), result)

    def test_failure_after_success_retains_remaining_parts_and_stops(self):
        self.seed()
        self.fail_on = 2
        result = self.drain()
        self.assertEqual(result['status'], 'fail')
        self.assertEqual(result['posts_attempted'], 2)
        self.assertEqual(result['deleted'], 1)
        self.assertEqual(self.db.xlen('uplink:echo'), 8)
        self.fail_on = None
        self.assertEqual(self.drain()['deleted'], 8)

    def test_post_limit_keeps_unsent_parts_for_next_cycle(self):
        self.seed()
        self.cfg.SCAN_UPLOAD_MAX_POSTS_PER_CYCLE = 2
        result = self.drain()
        self.assertEqual(result['stop_reason'], 'post_limit')
        self.assertEqual(result['deleted'], 2)
        self.assertEqual(self.db.xlen('uplink:echo'), 7)

    def test_time_budget_checked_before_each_new_post(self):
        self.seed()
        self.per_post_seconds = 10
        self.cfg.SCAN_UPLOAD_MAX_SECONDS_PER_CYCLE = 15
        result = self.drain()
        self.assertEqual(result['stop_reason'], 'time_limit')
        self.assertEqual(result['posts_attempted'], 2)
        self.assertEqual(self.db.xlen('uplink:echo'), 7)

    def test_empty_queue_does_not_spin(self):
        self.seed(0)
        result = self.drain()
        self.assertEqual(result['posts_attempted'], 1)
        self.assertEqual(result['stop_reason'], 'empty')

    def test_delete_failure_does_not_repeat_acknowledged_batch(self):
        self.seed()
        self.db.xdel = Mock(side_effect=RuntimeError('Redis unavailable'))
        result = self.drain()
        self.assertEqual(result['stop_reason'], 'no_progress')
        self.assertEqual(result['posts_attempted'], 1)
        self.assertEqual(self.db.xlen('uplink:echo'), 9)

    def test_unexpected_failure_retains_queue_and_records_error(self):
        self.seed()
        self.env['_northbound_upload_scans_once'] = Mock(side_effect=RuntimeError('Redis down'))
        result = self.drain()
        self.assertEqual(result['stop_reason'], 'failure')
        self.assertIn('Redis down', result['error'])
        self.assertEqual(self.db.xlen('uplink:echo'), 9)

    def test_scheduled_entry_point_drains_and_still_runs_ap_upload(self):
        self.seed()
        result = self.env['_northbound_upload_once']()
        self.assertEqual(result['deleted'], 9)
        self.env['_upload_ap_reports_once'].assert_called_once_with()


if __name__ == '__main__':
    unittest.main()
