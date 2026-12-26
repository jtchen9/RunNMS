"""Run as a standalone script. Requires redis-server on PATH. No live NMS connections."""
import json
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import redis


def ttl(key):
    remaining = r.ttl(key)
    assert 172795 <= remaining <= 172800, (key, remaining)


def seed(key):
    seconds, micros = r.time()
    now = seconds * 1000 + micros // 1000
    for hours in (50, 47):
        r.xadd(key, {"age": hours}, id=f"{now - hours*3600000}-0")


def check_history(key):
    ttl(key)
    rows = r.xrange(key)
    assert len(rows) == 2 and rows[0][1] == {"age": "47"}, rows


class Retention(unittest.TestCase):
    def setUp(self):
        # This client belongs exclusively to the child process started below.
        self.assertEqual(r.info("server")["process_id"], child.pid)
        r.flushdb()

    def registration(self):
        fields = dict(experiment_id="isolated", registration_uid="a"*32,
                      state="registered", end_at="2020-01-01-00:00:00")
        return r.xadd(reg, fields), completion._identity(fields)

    def test_retry_then_success(self):
        xid, identity = self.registration()
        done, result = completion.complete_once(xid, identity, lambda _: {"status": "error"})
        self.assertFalse(done)
        self.assertEqual(r.ttl(reg), -1)
        self.assertEqual(r.xrange(reg)[0][0], xid)
        done, result = completion.complete_once(xid, identity, lambda _: {"status": "ok"})
        self.assertTrue(done)
        self.assertEqual(result["status"], "finalized")
        self.assertEqual(r.xrange(reg)[0][1]["state"], "completed")
        ttl(reg)
        completion._record(result)
        ttl(reg + ":completion:last_result")
        r.pexpire(reg, 1)
        time.sleep(.02)
        self.assertFalse(r.exists(reg))
        self.registration()
        self.assertEqual(r.ttl(reg), -1)

    def test_changed_during_notification(self):
        xid, identity = self.registration()
        def replace(_):
            r.delete(reg)
            r.xadd(reg, {"state": "preparing"})
            return {"status": "ok"}
        result = completion.complete_once(xid, identity, replace)[1]
        self.assertEqual(result["status"], "registration_changed")
        self.assertEqual(r.ttl(reg), -1)
        self.assertEqual(r.xrange(reg)[0][1]["state"], "preparing")

    def test_mixed_registry(self):
        xid, identity = self.registration()
        r.xadd(reg, {"state": "preparing"})
        completion.complete_once(xid, identity, lambda _: {"status": "ok"})
        self.assertEqual(r.ttl(reg), -1)
        self.assertEqual(r.xlen(reg), 2)

    def test_ack(self):
        for name in ("AP1", "twin-scout-alpha"):
            key = c.key_cmdack_stream(name)
            seed(key)
            r.hset(c.KEY_WHITELIST_SCANNER_META, name, "{}")
            xid = r.xadd(c.key_cmd_stream(name), {"action": "scan.once"})
            result = cmd.cmd_ack(name, cmd.CmdAck(cmd_id=xid, status="ok"))
            self.assertEqual(result["deleted"], 1)
            check_history(key)
            self.assertEqual(r.xrevrange(key, count=1)[0][1]["cmd_id"], xid)
        self.assertEqual(r.ttl(c.KEY_WHITELIST_SCANNER_META), -1)

    def test_legacy_trim_fallback(self):
        from tools import redis_retention as history
        key = "test:legacy"
        for i in range(1, 260):
            r.xadd(key, {"age": "old"}, id=f"{i}-0")
        seed(key)
        # Simulate a server returning an unsupported MINID error.
        script = history._APPEND.replace("'MINID'", "'NO_MINID'")
        r.eval(script, 1, key, 20000, "new", "1")
        check_history(key)

    def test_idle_expiration(self):
        from tools import redis_retention as history
        key = "test:idle"
        short = history._APPEND.replace("local ttl = 172800", "local ttl = 1")
        r.eval(short, 1, key, 100, "new", "1")
        self.assertTrue(r.exists(key))
        time.sleep(1.1)
        self.assertFalse(r.exists(key))

    def test_local_event(self):
        seed(mirror)
        traffic._push_event("robot", "s", "traffic.session.start", "ok")
        check_history(mirror)
        self.assertEqual(r.xlen(c.KEY_TRAFFIC_EVENT_STREAM), 1)
        self.assertEqual(r.ttl(c.KEY_TRAFFIC_EVENT_STREAM), -1)

    def dispatch(self):
        fields = dict(scanner="robot", action="traffic.session.start",
                      execute_at="2020-01-01-00:00:00",
                      args_json=json.dumps(dict(session_id="s", reverse=False)))
        xid = r.xadd(c.KEY_TRAFFIC_CMD_STREAM, fields)
        remote.dispatch_due(xid, fields)
        key = remote._key("handoff", xid)
        ttl(key)
        r.expire(key, 60)
        remote.dispatch_due(xid, fields)
        self.assertLessEqual(r.ttl(key), 60)
        rows = r.xrange(c.key_cmd_stream("robot"))
        self.assertEqual(len(rows), 1)
        execution = rows[0][1]["traffic_execution_id"]
        ttl(remote._key("execution", execution))
        return dict(scanner="robot", execution_id=execution, session_id="s",
                    kind="event", status="ok", record_id="a"*32,
                    action="traffic.session.start")

    def test_remote_retry_and_delayed_result(self):
        seed(mirror)
        event = self.dispatch()
        def send(item):
            self.assertEqual(remote.ingest_records("robot", [item]), ([item["record_id"]], []))
        send(event)
        check_history(mirror)
        accepted = remote._key("accepted", "robot:" + event["record_id"])
        ttl(accepted)
        r.expire(accepted, 60)
        send(event)
        self.assertLessEqual(r.ttl(accepted), 60)
        self.assertEqual(r.xlen(c.KEY_TRAFFIC_EVENT_STREAM), 1)
        self.assertEqual(r.xlen(mirror), 2)
        context = remote._key("execution", event["execution_id"])
        r.expire(context, 30)
        result = dict(event, kind="result", record_id="b"*32)
        send(result)
        send(result)
        ttl(remote._key("accepted", "robot:" + result["record_id"]))
        self.assertEqual(r.xlen(c.KEY_TRAFFIC_RESULT_STREAM), 1)
        self.assertLessEqual(r.ttl(context), 30)
        r.delete(context)
        accepted, rejected = remote.ingest_records("robot", [dict(event, record_id="c"*32)])
        self.assertFalse(accepted)
        self.assertIn("unknown execution", rejected[0]["detail"])

    def test_debug_payload(self):
        with patch.object(nb.requests, "post") as post, patch.object(r, "set", wraps=r.set) as writes:
            post.return_value.json.return_value = {"status": "ok"}
            self.assertTrue(nb._post_upload_scan_batch([])[0])
            self.assertTrue(nb._post_report_status({})[0])
            for key in (c.KEY_NB_LAST_UPLOAD_PAYLOAD, c.KEY_NB_LAST_STATUS_PAYLOAD):
                ttl(key)
                self.assertTrue(any(call.args[0] == key and call.kwargs.get("ex") == 172800
                                    for call in writes.call_args_list))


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
            c.TRAFFIC_SERVER_HOST = "127.0.0.1"
            c.TRAFFIC_SERVER_PORTS = [5201]
            c.TRAFFIC_LOCAL_SERVER_ENABLED = False
            import m4Commands as cmd
            import m7Traffic as traffic
            import m7TrafficRemote as remote
            from tools.experiment_completion import nms_experiment_completion as completion
            with patch.dict(sys.modules, {"requests": Mock(), "urllib3": Mock()}):
                import m5Northbound as nb
            reg = c.KEY_EXPERIMENT_REGISTRY
            mirror = c.KEY_TRAFFIC_EVENT_TEMP_STREAM
            with patch("tools.battery.nms_battery_api.record_end"):
                unittest.main(verbosity=2)
        finally:
            child.terminate()
            child.wait(timeout=10)
