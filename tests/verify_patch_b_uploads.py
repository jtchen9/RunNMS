"""Standalone integration test. Starts a private, non-persistent Redis child."""
import asyncio
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import redis

STAMP = "2026-12-26-12:00:00"
ROBOT = "twin-scout-alpha"


class Uploads(unittest.TestCase):
    def setUp(self):
        self.assertEqual(r.info("server")["process_id"], child.pid)
        r.flushdb()
        for name, kind in [(ROBOT, "robot"), ("AP1", "ap")]:
            r.sadd(c.KEY_REGISTRY, name)
            r.hset(c.KEY_WHITELIST_SCANNER_META, name, "{}")
            r.hset(c.key_scanner_meta(name), "device_type", kind)
        self.store = runtime.store()

    def start(self):
        uid = secrets.token_hex(16)
        fields = dict(nms_id="test", lab_id="test", experiment_id=uid, registration_uid=uid,
                      session_id="default", registered_at=STAMP, command_count=1)
        self.store.create(fields, [("command_sheet_file", ("test.csv", b"csv", "text/csv"))],
                          dict(phase="awaiting_attempt", attempt=0, updated_at=STAMP), uid)
        self.store.activate(uid, dict(commands=[], initial_positions=[]), reg,
                            dict(fields, state="preparing"), STAMP,
                            upload_keys=registration_streams(c, [ROBOT, "AP2"]))
        return uid

    def report(self):
        asyncio.run(robot.ingest(ROBOT, b"[]"))
        ap.ap_traffic("AP1", ap.APTrafficReq(time_start=STAMP, time_end=STAMP))

    def test_csv_entry_point(self):
        from io import BytesIO
        from fastapi import UploadFile
        from tools.preparation import nms_preparation_registration as registration
        from tools.battery import nms_battery_api
        manifest = dict(commands=[dict(scanner=ROBOT)], initial_positions=[])
        self.report()
        with patch.object(registration, "validate", return_value=(manifest, {})), \
                patch.object(nms_battery_api, "initialize_registration"):
            result = asyncio.run(registration.register(
                UploadFile(BytesIO(b"test"), filename="test.csv"), None, "default"))
        self.assertTrue(result["registered"])
        for key in queues:
            self.assertEqual(r.xlen(key), 0)
            self.assertIn(r.ttl(key), (172799, 172800))

    def test_concurrent_upload(self):
        from tools import upload_streams
        reset = upload_streams.reset_uploads
        calls = []
        def race(pipe, keys, deadline):
            reset(pipe, keys, deadline)
            if not calls:
                r.xadd(queues[0], {"arrived": "before registration"})
            calls.append(deadline)
        with patch.object(upload_streams, "reset_uploads", side_effect=race):
            self.start()
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0], calls[1])
        self.assertEqual(r.xlen(queues[0]), 0)
        self.assertEqual(r.xlen(reg), 1)

    def test_registration(self):
        protected = [c.key_cmd_stream(ROBOT), c.key_cmdack_stream(ROBOT),
                     c.KEY_MOBILITY_CMD_STREAM, c.KEY_TRAFFIC_CMD_STREAM,
                     c.KEY_TRAFFIC_RESULT_STREAM, c.KEY_TRAFFIC_EVENT_STREAM, "other:uplink:test"]
        for k in protected:
            r.xadd(k, {"keep": "1"})
        old = {k: r.xadd(k, {"old": "1"}) for k in queues}
        uid = self.start()
        for k in queues + [c.key_ap_uplink_stream("AP2")]:
            self.assertEqual(r.xlen(k), 0)
            self.assertIn(r.ttl(k), (172799, 172800))
        self.assertEqual(self.store.load(uid)["runtime"]["phase"], "awaiting_attempt")
        self.report()
        for k in queues:
            self.assertEqual(r.xdel(k, old[k]), 0)
            self.assertEqual(r.xlen(k), 1)
        for k in protected:
            self.assertEqual(r.xlen(k), 1)
            self.assertEqual(r.ttl(k), -1)

    def test_retry_cancel_and_next_registration(self):
        uid = self.start()
        self.report()
        for k in queues:
            r.expire(k, 60)
        self.store.claim(uid, "worker", STAMP)
        doc = self.store.begin(uid, "worker", STAMP)
        self.store.fail(uid, "worker", doc["runtime"]["token"], STAMP, "test")
        self.store.begin(uid, "worker", "2026-12-26-12:01:01")
        self.store.request_cancel(uid, STAMP)
        self.store.finish(uid, "worker")
        r.delete(reg)
        for k in queues:
            self.assertEqual(r.xlen(k), 1)
            self.assertIn(r.ttl(k), (59, 60))
        self.start()
        for k in queues:
            self.assertEqual(r.xlen(k), 0)
            self.assertIn(r.ttl(k), (172799, 172800))

    def test_invalid_or_busy_does_not_clear(self):
        r.xadd(queues[0], {"old": "1"})
        r.set(queues[1], "unexpected")
        with self.assertRaises(Conflict):
            self.start()
        self.assertFalse(r.exists(reg))
        self.assertEqual(r.get(queues[1]), "unexpected")
        r.xadd(reg, {"state": "registered"})
        with self.assertRaises(Conflict):
            self.start()
        self.assertEqual(r.xlen(queues[0]), 1)

    def test_fixed_ttl_monitor_and_ap(self):
        self.start()
        for k in queues:
            r.expire(k, 60)
        self.report()
        sample = dict(schema=robot.SCHEMA, report_id="a"*32, status="completed",
                      started_epoch=1, completed_epoch=2, measurements=dict(
                          schema="ax210-monitor-survey-1", normalization_applied=False, entries=[]))
        for expected in (False, True):
            self.assertEqual(robot.accept(sample, ROBOT, c, STAMP)["duplicate"], expected)
        self.assertEqual(r.xlen(queues[0]), 2)
        for k in queues:
            self.assertIn(r.ttl(k), (59, 60))
            r.pexpire(k, 10)
        time.sleep(.05)
        self.assertFalse(r.exists(*queues))

    def test_outside_registration_and_late_join(self):
        self.report()
        for k in queues:
            self.assertIn(r.ttl(k), (172799, 172800))
        self.start()
        r.expire(self.store.active_key, 45)
        r.delete(*queues)
        self.report()
        for k in queues:
            self.assertIn(r.ttl(k), (44, 45))
if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    password = secrets.token_hex(20)
    with tempfile.TemporaryDirectory() as tmp:
        child = subprocess.Popen(["redis-server", "--bind", "127.0.0.1", "--port", str(port),
                                  "--save", "", "--appendonly", "no", "--requirepass", password,
                                  "--dir", tmp, "--loglevel", "warning"], cwd=tmp)
        try:
            r = redis.Redis(host="127.0.0.1", port=port, password=password, decode_responses=True)
            for _ in range(100):
                if child.poll() is not None:
                    raise RuntimeError("Isolated Redis failed to start")
                try:
                    with socket.create_connection(("127.0.0.1", port), .1):
                        break
                except OSError:
                    time.sleep(.02)
            if r.info("server")["process_id"] != child.pid:
                raise RuntimeError("Unexpected Redis instance")
            with patch("socket.gethostname", return_value="jt-office"), patch.object(redis.Redis, "from_url", return_value=r):
                import config as c
            import m3Ingest as robot
            import m6AP as ap
            from tools.preparation import nms_preparation_runtime as runtime
            from tools.preparation.nms_preparation_delivery import Conflict
            from tools.upload_streams import registration_streams
            reg = c.KEY_EXPERIMENT_REGISTRY
            queues = [c.key_uplink_stream(ROBOT), c.key_ap_uplink_stream("AP1")]
            unittest.main(verbosity=2)
        finally:
            child.terminate()
            child.wait(timeout=10)
