import copy
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import m3Ingest as ingest


def report():
    return dict(schema=ingest.SCHEMA, report_id='3d803db86c82474f84b59c141c0292c3',
                status='recovery_complete', restore_ok=True,
                started_epoch=1796645045.0, completed_epoch=1796645050.0,
                capture_manifest={'recovery_only': True, 'status': 'recovery_complete'},
                measurements={'schema': 'ax210-monitor-survey-1',
                              'normalization_applied': False, 'entries': []})


class RecoveryStatusTests(unittest.TestCase):
    def test_recovery_diagnostic_reaches_uplink_without_inventing_measurements(self):
        db = Mock(); db.eval.return_value = 1
        cfg = SimpleNamespace(r=db, KEY_EXPERIMENT_REGISTRY="registry:experiment", UPLOAD_BATCH_MAX_BYTES=100000,
                              key_uplink_stream=lambda s: 'uplink:' + s)
        source = report(); original = copy.deepcopy(source)
        with patch.object(ingest, 'BeaconCatalog', side_effect=ValueError('No tables needed')):
            receipt = ingest.accept(source, 'twin-scout-alpha', cfg, 'now')
        self.assertEqual(receipt['status'], 'accepted')
        self.assertEqual(receipt['report_id'], source['report_id'])
        self.assertEqual(source, original)
        args = db.eval.call_args.args
        latest = json.loads(args[args[1]+3]); payload = json.loads(args[-1])
        self.assertEqual(latest['entries'], 0)
        self.assertEqual(payload['item']['entries'], [])
        self.assertEqual(payload['item']['monitor_report']['status'], 'recovery_complete')
        self.assertTrue(payload['item']['monitor_report']['capture_manifest']['recovery_only'])

    def test_unknown_status_still_rejected(self):
        source = report(); source['status'] = 'invented'
        with self.assertRaisesRegex(ValueError, 'Invalid survey status'):
            ingest.validate(source)

    def test_recovery_requires_existing_timestamp_and_measurement_validation(self):
        for change in ({'completed_epoch': 0}, {'measurements': {}}, {'started_epoch': float('nan')}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                ingest.validate({**report(), **change})

    def test_existing_statuses_remain_accepted(self):
        for status in ('completed', 'partial', 'failed', 'interrupted', 'restore_failed',
                       'analysis_failed', 'no_usable_frames', 'skipped_busy'):
            with self.subTest(status=status):
                ingest.validate({**report(), 'status': status})


if __name__ == '__main__':
    unittest.main()
