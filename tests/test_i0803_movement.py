"""Set I0803_ARCHIVE and I0803_TRACE to the December 31 ZIP and JSONL."""
import json
import os
import sys
import tempfile
import unittest
import zipfile
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'tools'))
import movement_evidence as me
import temporal_dataset_core as core
import temporal_dataset_export as export


class Movement(unittest.TestCase):
    scope = dict(experiment_id='demo', registration_uid='run1', execution_id='x')
    report = dict(last_command='mobility.turn_move_turn.forward', last_command_received_ts=100,
                  last_command_finished_ts=120, last_exec_status='completed',
                  motor_stop_confirmed=True, last_location_result=dict(
                      movement_evidence=dict(skipped=True, pre_kind='none', post_kind='none')))

    def test_status(self):
        self.assertIsNone(me.compact('r', {}, self.report))
        item = me.compact('r', self.scope, self.report)
        self.assertEqual(item['motion_effect'], 'stationary')
        self.assertEqual(item['motion_end_utc'], me.iso(120))
        for changes in [dict(last_exec_status='error'), dict(last_location_result={}),
                        dict(motor_stop_confirmed=False)]:
            self.assertEqual(me.compact('r', self.scope, dict(self.report, **changes))['motion_effect'],
                             'unknown')
        self.assertIsNone(me.compact('r', self.scope, dict(self.report, motor_stop_confirmed=False))
                          ['motion_end_utc'])
        def attempt(n):
            return me.compact('r', self.scope, dict(self.report, move2scan_evidence=dict(
                command_id='sync', attempt=n, motion_finished_epoch=107)))
        self.assertNotEqual(attempt(0)['event_id'], attempt(1)['event_id'])
        self.assertEqual(attempt(0)['motion_end_utc'], me.iso(107))

    def test_outbox(self):
        cfg = SimpleNamespace(KEY_PREFIX='test:', r=MagicMock())
        me.preserve(cfg, 'r', self.scope, self.report)
        pipe = cfg.r.pipeline.return_value.__enter__.return_value
        name, field, data = pipe.hsetnx.call_args.args
        pipe.expire.assert_any_call(name, 48*3600)
        pipe.expire.assert_any_call(name + ':history', 48*3600)
        pipe.hsetnx.assert_any_call(name + ':history', field, data)
        pipe.execute.assert_called_once()
        cfg.r.hgetall.return_value = {field: data}
        snap = dict(experiment=dict(self.scope, state='running'), nms_status={})
        for _ in range(2):
            self.assertEqual(me.attach(cfg, snap), (name, [field]))
        cfg.r.hdel.assert_not_called()
        snap['experiment']['registration_uid'] = 'run2'
        self.assertIsNone(me.attach(cfg, snap))

    def test_clip_and_identity(self):
        item = me.compact('r', self.scope, self.report)
        exp = dict(self.scope)
        snap = dict(experiment=exp, nms_status=dict(movement_evidence=[item]))
        s = SimpleNamespace(session_id='a', session_uid='b', origin=core.parse_time(me.iso(90)),
                            archive=dict(session_meta=self.scope, manifest=self.scope,
                                         frames=[dict(snapshot=snap)]))
        clip = dict(clip_id='one', source_start_sec=15, source_end_sec=20, dataset_start_sec=0)
        row, = me.project(s, [clip], lambda *args: 'id')
        self.assertEqual((row['start_offset_sec'], row['end_offset_sec']), (-5, 15))
        exp['registration_uid'] = 'other'
        with self.assertRaises(ValueError):
            me.project(s, [clip], lambda *args: 'id')

    @unittest.skipUnless(os.getenv('I0803_ARCHIVE') and os.getenv('I0803_TRACE'), 'external replay')
    def test_dec31(self):
        sources = core.load_sources([Path(os.environ['I0803_ARCHIVE'])])
        s, = sources.values()
        clips = core.plan_clips(sources)
        frames = s.archive['frames']
        self.assertFalse(me.project(s, clips, None))
        scans = {i['monitor_report']['report_id']: i['monitor_report']['move2scan']
                 for m in s.archive['measurements'] for i in m['raw']['items']}
        self.assertEqual(len(scans), 198)
        pending, rows, failed = {}, [], []
        matches = 0
        with open(os.environ['I0803_TRACE'], encoding='utf-8-sig') as src:
            for line in src:
                e = json.loads(line)
                d = e['data']
                k = e['scanner'], e['trace_id']
                if e['event'] == 'mobility_report_received':
                    pending.pop(k, None)
                    ev = d.get('move2scan_evidence') or {}
                    if d.get('last_exec_status') == 'error':
                        failed.append((k[0], d))
                    g = scans.get(ev.get('report_id'))
                    if g:
                        self.assertEqual((g['scanner'], g['command_id'], g['attempt']),
                                         (k[0], ev['command_id'], ev['attempt']))
                        matches += 1
                        pending[k] = g, d
                elif e['event'] == 's3_pose_solved' and k in pending and d.get('movement_evidence'):
                    g, report = pending.pop(k)
                    report['last_location_result'] = dict(movement_evidence=d['movement_evidence'])
                    rows.append(me.compact(k[0], g, report))
        self.assertEqual(matches, 198)
        self.assertEqual(len(rows), 195)
        self.assertEqual(Counter(x['translation_executed'] for x in rows), {True:144, False:51})
        self.assertEqual(sum(x['translation_executed'] is False and x['rotation_executed'] is True
                             for x in rows), 8)
        self.assertEqual(sum(x['motion_effect']=='stationary' for x in rows), 43)
        (robot, error), = failed
        self.assertIsNone(me.compact(robot, {}, error))
        # Legacy failure has no join. Simulate the new issue-time binding explicitly.
        failed_row = me.compact(robot, s.archive['session_meta'], error)
        self.assertEqual(failed_row['error_code'], 'TURN_EXEC_FAIL')
        self.assertIsNone(failed_row['scan_report_id'])
        self.assertNotEqual(failed_row['motion_effect'], 'stationary')
        # Replay new envelope in memory, including duplicate delivery.
        for frame, item in zip(frames, rows + rows[:1]):
            frame['snapshot']['nms_status']['movement_evidence'] = [item]
        data = export.build_archive_data(sources, clips)
        self.assertEqual(data['dataset']['counts']['movement_evidence'], 195)
        self.assertEqual(sum(len(x['provenance']) for x in data['records']
                             if x['kind']=='movement'), 196)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'temporal.zip'
            export.write_package(path, data)
            with zipfile.ZipFile(path) as z:
                self.assertEqual(len(z.read('movement_evidence.jsonl').splitlines()), 195)
