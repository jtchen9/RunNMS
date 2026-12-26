"""Standalone isolated integration checks. Never loads RunNMS config or a live client."""
import contextlib
import io
import json
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import redis

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tools import redis_legacy_cleanup as cleanup

UID = "d" * 32
MON = "nms:monitor:latest:twin-scout-bravo"
ACK = "nms:cmdack:twin-scout-alpha"
UPLOAD = "nms:uplink:twin-scout-alpha"


def call(*argv):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf), patch.dict(sys.modules, {"config": cfg}):
        code = cleanup.main(list(argv))
    return code, buf.getvalue()


def snapshot():
    return {k: (r.dump(k), r.ttl(k) == -1) for k in r.scan_iter()}


def seed_probe(**values):
    doc = dict(registered=True, locally_closed=True, probe_deleted=True, pending_events=[],
               snapshot=dict(registration_uid=UID, experiment_id="PreparationProtocol_abc",
                             state="preparing"))
    doc.update(values)
    r.set(cleanup.RECORD + UID, json.dumps(doc))
    r.set(cleanup.CURRENT, UID)
    r.sadd(cleanup.INDEX, UID)


def old_entries(key, n):
    with r.pipeline(transaction=False) as pipe:
        for i in range(n):
            pipe.xadd(key, {"detail": "old"}, id=f"{i+1}-0")
        pipe.execute()


class Cleanup(unittest.TestCase):
    def setUp(self):
        self.assertEqual(r.info("server")["process_id"], child.pid)
        r.flushdb()
        r.set(MON, "old scan")

    def test_inventory_dry_run_execute_verify(self):
        r.sadd("nms:registry:scanners", "AP1")
        r.hset("nms:registry:whitelist_scanner_meta", "AP1", "{}")
        for k in ("nms:bundle:index", "nms:traffic:remote:port_cursor:",
                  "nms:scanner:alpha:meta", "nms:mobility:tag_map_json",
                  "nms:maintenance:alpha:wheel", "nms:unexpected:test",
                  "lab:test", "dtlake:test", "radiomap:test"):
            r.set(k, "private")
        r.xadd("nms:cmd:alpha", {"action": "operational"})
        r.xadd("nms:traffic:results", {"keep": "yes"})
        r.set("nms:monitor:latest:julia", "valid", ex=600)
        protected = snapshot()
        protected.pop(MON)
        r.xadd(cleanup.REG, dict(state="completed", final_result="success", finalize_notified_at="ok"))
        r.set(cleanup.RESULT, '{"status":"finalized"}')
        seed_probe()
        for k in (UPLOAD, "nms:ap_uplink:AP1"):
            r.xdel(k, r.xadd(k, {"seed": 1}))
        for group, n in [("handoff", 45), ("execution", 44), ("accepted", 85)]:
            for i in range(n):
                r.set(f"nms:traffic:remote:{group}:{i}", "private")
        old_entries(ACK, 12447)
        old_entries(cleanup.TEMP, 41)
        for i in range(22):
            r.xadd(ACK, {"detail": "new"})
        before = snapshot()
        code, output = call()
        self.assertEqual(code, 0)
        self.assertIn("KiB", output)
        self.assertNotIn("dtlake", output)
        code, output = call("dry-run")
        self.assertEqual(code, 0)
        self.assertIn("12488", output)
        self.assertNotIn("private", output)
        token = output.split("--confirm ")[1].strip()
        self.assertEqual(call("verify")[0], 1)
        self.assertEqual(snapshot(), before)
        code, output = call("execute", "--confirm", token)
        self.assertEqual(code, 0, output)
        self.assertEqual(r.xlen(ACK), 22)
        self.assertEqual(r.xlen(cleanup.TEMP), 0)
        self.assertTrue(all(row["detail"] == "new" for _, row in r.xrange(ACK)))
        after = snapshot()
        self.assertEqual(set(before), set(after))
        for k in protected:
            self.assertEqual(after[k], protected[k])
        for k in set(after) - set(protected):
            self.assertTrue(172790 <= r.ttl(k) <= 172800, k)
        self.assertLessEqual(r.ttl("nms:monitor:latest:julia"), 600)
        self.assertEqual(call("verify")[0], 0)
        self.assertNotIn("--confirm", call("dry-run")[1])
        self.assertEqual(snapshot(), after)

    def test_explicit_confirmation_and_existing_ttl(self):
        key = "nms:monitor:latest:long"
        r.set(key, "protected", ex=604800)
        before = snapshot()
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            call("execute")
        p = cleanup.plan(r, "test")
        self.assertIn(key, p.skipped)
        self.assertNotIn(key, p.actions)
        self.assertEqual(snapshot(), before)

    def test_open_or_undelivered_probe(self):
        for opts in [dict(locally_closed=False), dict(probe_deleted=False),
                     dict(pending_events=["unsent"]), dict(blocked={"events": True})]:
            seed_probe(**opts)
            p = cleanup.plan(r, "test")
            self.assertEqual(set(p.actions), {MON})
            self.assertEqual(len(p.skipped), 3)
        seed_probe()
        r.sadd(cleanup.INDEX, "missing")
        self.assertIn(cleanup.INDEX, cleanup.plan(r, "test").skipped)

    def test_protected_streams(self):
        r.xadd(UPLOAD, {"pending": 1})
        r.xadd("nms:ap_uplink:AP1", {"pending": 1})
        r.xadd(ACK, {"detail": "important"}, id="1-0")
        r.xgroup_create(ACK, "consumer")
        r.set(cleanup.TEMP, "not a stream")
        p = cleanup.plan(r, "test")
        self.assertEqual(len(p.skipped), 4)
        self.assertEqual(set(p.actions), {MON})
        cleanup.execute(r, p, p.token)
        self.assertEqual(r.xlen(ACK), 1)
        self.assertEqual(r.ttl(UPLOAD), -1)
        self.assertEqual(call("verify")[0], 1)

    def test_active_or_uncertain_registry(self):
        for k in [cleanup.ACTIVE, cleanup.LOCK, "nms:traffic:_temp:running:robot:s",
                  cleanup.TRAFFIC_CMD, cleanup.REG]:
            r.xadd(k, {"state": "registered"})
            p = cleanup.plan(r, "test")
            with self.assertRaises(cleanup.Unsafe):
                cleanup.execute(r, p, p.token)
            self.assertEqual(r.ttl(MON), -1)
            r.delete(k)
        r.xadd(cleanup.REG, {"state": "completed"})
        self.assertTrue(cleanup.plan(r, "test").blocked)

    def test_wrong_confirmation_or_changed_data(self):
        p = cleanup.plan(r, "test")
        with self.assertRaises(cleanup.Unsafe):
            cleanup.execute(r, p, "wrong")
        self.assertNotEqual(p.token, cleanup.plan(r, "another").token)
        r.set(MON, "new data")
        with self.assertRaises(cleanup.Unsafe):
            cleanup.execute(r, p, p.token)
        self.assertEqual(r.ttl(MON), -1)

    def test_concurrent_write(self):
        old_entries(ACK, 1)
        p = cleanup.plan(r, "test")
        original = cleanup.plan
        def changed(pipe, name):
            result = original(pipe, name)
            r.xadd(ACK, {"detail": "new"})
            return result
        with patch.object(cleanup, "plan", side_effect=changed):
            with self.assertRaises(redis.exceptions.WatchError):
                cleanup.execute(r, p, p.token)
        self.assertEqual(r.xlen(ACK), 2)
        self.assertEqual(r.ttl(MON), -1)

    def test_verification_detects_tampering(self):
        p = cleanup.plan(r, "test")
        cleanup.execute(r, p, p.token)
        r.set(MON, "unexpected", ex=172800)
        with self.assertRaises(cleanup.Unsafe):
            cleanup.verify_changes(r, p)
        r.persist(MON)
        self.assertEqual(call("verify")[0], 1)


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
            cfg = SimpleNamespace(r=r, KEY_PREFIX="nms:", KEY_EXPERIMENT_REGISTRY=cleanup.REG,
                                  hostname="isolated", NMS_NAME="test")
            unittest.main(verbosity=2)
        finally:
            child.terminate()
            child.wait(timeout=10)
