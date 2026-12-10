"""Offline HTTP/registration checks. No installed config, Redis, NMS or robots.

Uses FastAPI/TestClient and the application's registration function, with fake
registry/lifecycle dependencies. All battery files live in temporary directories.
Run: python testSM/testBattery/step2_check.py
"""
import ast
import copy
import json
import sys
import tempfile
import threading
import types
import unittest
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
try:
    from fastapi import APIRouter, FastAPI, File, Form, HTTPException, UploadFile
    from fastapi.testclient import TestClient
except ImportError:
    raise SystemExit("Test dependencies: python -m pip install fastapi httpx python-multipart")
import nms_battery_api as api
import tools.preparation.nms_preparation_registration as registration
from nms_battery import BatteryStore, TIME_FMT

A, B = "twin-scout-alpha", "twin-scout-bravo"
T0, T1 = "2026-12-08-08:00:00", "2026-12-08-09:00:00"


def module(name, **values):
    result = types.ModuleType(name)
    result.__dict__.update(values)
    return result


class FakeLock:
    def __init__(self):
        self.held = False
        self.busy = False

    def acquire(self, blocking=False):
        if self.busy:
            return False
        self.held = True
        return True

    def owned(self):
        return self.held

    def release(self):
        self.held = False


class FakeRegistry:
    def __init__(self):
        self.rows = []

    def xrange(self, key, min="-", max="+"):
        return copy.deepcopy(self.rows)

    def smembers(self, key):
        return {A, B}


class Step2(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "robot_battery.json"
        self.store = BatteryStore(self.path)
        self.registry = FakeRegistry()
        self.lock = FakeLock()
        self.now = T0
        self.doc = None
        self.calls = []
        self.manifest = {
            "initial_positions": [{"scanner": r, "pose_required": False} for r in (A, B)],
            "commands": [{"scanner": r, "action": "scan.start", "category": "scan",
                          "t_offset_sec": 0, "row_number": i + 2, "args": {}}
                         for i, r in enumerate((A, B))],
        }

        def require_empty():
            if self.registry.rows:
                raise HTTPException(409, "An experiment is registered")

        def create(*args):
            self.calls.append("create")

        def activate(uid, manifest, key, fields, now):
            self.calls.append("activate")
            self.registry.rows = [("1-0", dict(fields))]

        runtime_store = types.SimpleNamespace(create=create, activate=activate)
        self.mods = {
            "config": module("config", r=self.registry, KEY_EXPERIMENT_REGISTRY="test:experiments",
                             KEY_REGISTRY="test:robots", TIME_FMT=TIME_FMT),
            "utility": module("utility", local_ts=lambda: self.now,
                              parse_local_dt=lambda s: datetime.strptime(s, TIME_FMT)),
            "m4Commands": module("m4Commands", __file__=str(ROOT / "m4Commands.py"),
                                 _nms_lab_id=lambda: "DemoRoom", _require_empty_experiment_registry=require_empty,
                                 m1Registry=types.SimpleNamespace(require_whitelisted=lambda name: None)),
            "m8mobility": module("m8mobility", _get_state=lambda scanner: "s0idle"),
            "nms_experiment_completion": module("nms_experiment_completion", lifecycle_lock=lambda: self.lock),
            "tools.preparation.nms_preparation_runtime": module("tools.preparation.nms_preparation_runtime", store=lambda: runtime_store,
                                              wake=lambda: self.calls.append("wake")),
            "tools.preparation.nms_preparation_gate": module("tools.preparation.nms_preparation_gate", ACTIVITY=threading.RLock(),
                                           active=lambda: self.doc),
            "experiment_csv": module("experiment_csv", CsvFormatError=type("CsvFormatError", (ValueError,), {})),
        }
        for context in [patch.dict(sys.modules, self.mods),
                        patch.object(api, "battery_store", return_value=self.store),
                        patch.object(registration, "validate", side_effect=lambda *a: (copy.deepcopy(self.manifest), {"ok": True}))]:
            context.start()
            self.addCleanup(context.stop)

        # Execute the exact CSV endpoint wrapper without importing unrelated robot
        # and background modules from the installed m4Commands application.
        source = ast.parse((ROOT / "m4Commands.py").read_text(encoding="utf-8-sig"))
        node = next(n for n in source.body if isinstance(n, ast.AsyncFunctionDef) and n.name == "cmd_load_csv_file")
        self.router = APIRouter()
        env = dict(router=self.router, Optional=Optional, Dict=Dict, Any=Any,
                   UploadFile=UploadFile, File=File, Form=Form)
        exec(compile(ast.Module(body=[node], type_ignores=[]), "m4Commands.py", "exec"), env)
        app = FastAPI()
        app.include_router(self.router)
        app.include_router(api.router)
        self.client = TestClient(app)
        self.addCleanup(self.client.close)

    def register(self, initial=None, profile=None):
        data = {}
        if initial is not None:
            data["initial_battery_percentages"] = initial if isinstance(initial, str) else json.dumps(initial)
        if profile is not None:
            data["battery_profile"] = profile
        return self.client.post("/cmd/_load_csv_file", files={"csv_file": ("BatteryTrial.csv", b"test,csv", "text/csv")}, data=data)

    def accepted(self, initial=None, profile=None):
        response = self.register(initial, profile)
        self.assertEqual(response.status_code, 200, response.text)
        self.uid = response.json()["registration_uid"]
        self.assertEqual(response.json()["state"], "preparing")
        return response

    def batch(self, readings):
        return self.client.post("/battery/update", json=readings)

    def update(self, percent, scanner=A, reset=False):
        return self.batch([[scanner, percent, reset]])

    def test_registration_omitted_readings(self):
        response = self.accepted()
        self.assertEqual(response.json()["commands_enqueued"], 0)
        self.assertEqual(self.calls, ["create", "activate", "wake"])
        for robot in (A, B):
            self.assertIsNone(self.store.estimate(self.uid, robot, now=T0))

    def test_registration_short_names(self):
        self.accepted({"alpha": 100, "bravo": 85})
        self.assertEqual(self.store.estimate(self.uid, A, now=T0)["estimated_percent"], 100)
        self.assertEqual(self.store.estimate(self.uid, B, now=T0)["estimated_percent"], 85)

    def test_registration_empty_string_and_whitespace_mean_no_readings(self):
        for raw in ("", "   "):
            with self.subTest(raw=raw):
                self.registry.rows = []
                self.accepted(raw)
                for robot in (A, B):
                    self.assertIsNone(self.store.estimate(self.uid, robot, now=T0))

    def test_registration_duplicate_short_and_full_ids_rejected(self):
        response = self.register({"alpha": 100, A: 90})
        self.assertEqual(response.status_code, 422)
        self.assertFalse(self.path.exists())
        self.assertEqual(self.calls, [])

    def test_registration_suggested_four_robot_value(self):
        robots = [A, B, "twin-scout-charlie", "twin-scout-delta"]
        self.manifest["initial_positions"] = [{"scanner": r, "pose_required": False} for r in robots]
        self.accepted({"alpha": 100, "bravo": 100, "charlie": 100, "delta": 100})
        for robot in robots:
            self.assertEqual(self.store.estimate(self.uid, robot, now=T0)["estimated_percent"], 100)

    def test_registration_all_readings_and_light_default(self):
        self.accepted({A: 100, B: 80}, "light")
        self.assertAlmostEqual(self.store.estimate(self.uid, A, now=T0)["estimated_remaining_minutes"], 1260)
        self.assertEqual(self.store.estimate(self.uid, B, now=T0)["estimated_percent"], 80)

    def test_registration_some_readings(self):
        self.accepted({A: 80})
        self.assertIsNone(self.store.estimate(self.uid, B, now=T0))
        self.assertEqual(self.store.estimate(self.uid, A, now=T0)["estimated_remaining_minutes"], 768)

    def test_bad_registration_inputs_leave_no_state(self):
        for initial in ['[]', '{bad', '{"'+A+'":80,"'+A+'":90}', {A: -1}, {A: 101},
                        {A: True}, {A: "80"}, {A: None}, {"AP1": 100}, {"unknown": 100}]:
            with self.subTest(initial=initial):
                response = self.register(initial)
                self.assertEqual(response.status_code, 422, response.text)
                self.assertEqual(self.calls, [])
                self.assertFalse(self.path.exists())
                self.assertEqual(self.registry.rows, [])

    def test_invalid_profile_leaves_no_state(self):
        self.assertEqual(self.register({A: 80}, "invalid").status_code, 422)
        self.assertFalse(self.path.exists())
        self.assertEqual(self.calls, [])

    def test_registration_busy_does_not_touch_baseline(self):
        self.accepted({A: 80})
        before = self.path.read_bytes()
        self.assertEqual(self.register({A: 100}).status_code, 409)
        self.assertEqual(before, self.path.read_bytes())

    def test_registration_storage_failure_does_not_activate(self):
        with patch.object(self.store, "begin", side_effect=OSError("disk full")):
            with self.assertLogs(api.logger, level="ERROR"):
                response = self.register({A: 80})
        self.assertEqual(response.status_code, 500)
        self.assertEqual(self.registry.rows, [])
        self.assertEqual(self.calls, [])
        self.assertFalse(self.lock.held)

    def test_new_experiment_omission_clears_old_reading_but_retains_rate(self):
        self.accepted({A: 80})
        self.now = T1
        self.assertTrue(self.update(75).json()["results"][0]["rate_updated"])
        old_uid = self.uid
        self.registry.rows = []  # Existing lifecycle has finished/deleted the old run.
        self.accepted()
        self.assertNotEqual(old_uid, self.uid)
        self.assertIsNone(self.store.estimate(self.uid, A, now=T1))
        response = self.update(90)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["results"][0]["rate_percent_per_hour"], 5)
        self.assertFalse(response.json()["results"][0]["rate_updated"])

    def test_preparation_retry_does_not_initialize_battery_again(self):
        self.accepted({A: 80})
        self.now = T1
        self.doc = {"runtime": {"phase": "retry_wait", "attempt": 2}}
        self.assertEqual(self.update(75).status_code, 200)
        self.assertEqual(self.store.estimate(self.uid, A, now=T1)["estimated_percent"], 75)
        self.assertEqual(self.calls.count("activate"), 1)

    def test_update_during_running(self):
        self.accepted({A: 80, B: 70})
        self.registry.rows[0][1].update(state="registered", start_at=T0, end_at="2026-12-08-12:00:00")
        self.now = T1
        before_rows = copy.deepcopy(self.registry.rows)
        response = self.update(75)
        self.assertEqual(response.status_code, 200, response.text)
        self.assertTrue(response.json()["results"][0]["rate_updated"])
        self.assertEqual(response.json()["results"][0]["battery"], {"estimated_percent": 75, "estimated_remaining_minutes": 900})
        self.assertEqual(self.registry.rows, before_rows)
        self.assertEqual(self.calls, ["create", "activate", "wake"])
        self.assertEqual(self.store.estimate(self.uid, B, now=T0)["estimated_percent"], 70)

    def test_update_small_drop_then_qualifying_drop(self):
        self.accepted({A: 80})
        self.now = "2026-12-08-08:30:00"
        self.assertFalse(self.update(79).json()["results"][0]["rate_updated"])
        self.now = T1
        response = self.update(75)
        self.assertEqual(response.json()["results"][0]["rate_percent_per_hour"], 5)

    def test_first_update_when_initial_omitted(self):
        self.accepted()
        self.now = T1
        response = self.update(60)
        self.assertEqual(response.status_code, 200)
        self.assertFalse(response.json()["results"][0]["rate_updated"])
        self.assertEqual(response.json()["results"][0]["battery"]["estimated_percent"], 60)

    def test_reset_baseline_does_not_learn(self):
        self.accepted({A: 80})
        self.now = T1
        response = self.update(100, reset=True)
        self.assertEqual(response.status_code, 200)
        self.assertFalse(response.json()["results"][0]["rate_updated"])
        self.assertEqual(response.json()["results"][0]["rate_percent_per_hour"], 6.25)

    def test_unknown_robot_cannot_write(self):
        self.accepted({A: 80})
        before = self.path.read_bytes()
        self.now = T1
        self.assertEqual(self.update(70, scanner="AP1").status_code, 422)
        self.assertEqual(self.update(70, scanner="twin-scout-charlie").status_code, 422)
        self.assertEqual(self.path.read_bytes(), before)

    def test_deleted_completed_expired_or_ambiguous_registry_cannot_write(self):
        self.accepted({A: 80})
        rows = copy.deepcopy(self.registry.rows)
        before = self.path.read_bytes()
        variants = [[], [("1-0", dict(rows[0][1], state="completed"))],
                    [("1-0", dict(rows[0][1], state="registered", end_at=T0))], rows + rows]
        self.now = T1
        for v in variants:
            with self.subTest(rows=v):
                self.registry.rows = v
                self.assertEqual(self.update(70).status_code, 409)
                self.assertEqual(self.path.read_bytes(), before)

    def test_cancellation_pending_cannot_write(self):
        self.accepted({A: 80})
        self.doc = {"runtime": {"cancel_requested": True}}
        self.now = T1
        self.assertEqual(self.update(70).status_code, 409)

    def test_update_lock_busy(self):
        self.accepted({A: 80})
        self.lock.busy = True
        self.now = T1
        self.assertEqual(self.update(70).status_code, 409)

    def test_update_validation_and_no_time_manipulation(self):
        self.accepted({A: 80})
        self.now = T1
        for bad in [-1, 101, "75", True, None]:
            with self.subTest(bad=bad):
                self.assertEqual(self.update(bad).status_code, 422)
        self.assertEqual(self.update(70, reset="false").status_code, 422)
        response = self.batch([[A, 70, False, T0]])
        self.assertEqual(response.status_code, 422)

    def test_update_write_failure_preserves_last_reading(self):
        self.accepted({A: 80})
        self.now = T1
        before = self.path.read_bytes()
        with patch("nms_battery.os.replace", side_effect=OSError("disk full")):
            with self.assertLogs(api.logger, level="ERROR"):
                self.assertEqual(self.update(70).status_code, 500)
        self.assertEqual(self.path.read_bytes(), before)
        self.assertFalse(self.lock.held)

    def test_openapi_and_router_binding(self):
        schema = self.client.get("/openapi.json").json()
        self.assertNotIn("/battery/update/{scanner}", schema["paths"])
        endpoint = schema["paths"]["/battery/update"]["post"]
        self.assertEqual(endpoint["tags"], schema["paths"]["/cmd/_load_csv_file"]["post"]["tags"])
        self.assertEqual(endpoint["tags"], ["4 Commands (Polling)"])
        body = endpoint["requestBody"]["content"]["application/json"]["schema"]
        self.assertEqual(body["type"], "array")
        self.assertEqual(body["items"]["minItems"], 3)
        self.assertEqual(body["items"]["maxItems"], 3)
        self.assertNotIn("registration_uid", json.dumps(endpoint))
        request = schema["paths"]["/cmd/_load_csv_file"]["post"]["requestBody"]
        ref = request["content"]["multipart/form-data"]["schema"]["$ref"].split("/")[-1]
        fields = schema["components"]["schemas"][ref]
        self.assertNotIn("initial_battery_percentages", fields.get("required", []))
        battery = fields["properties"]["initial_battery_percentages"]
        self.assertIsNone(battery.get("default"))
        self.assertEqual(json.loads(battery["example"]),
                         {"alpha": 100, "bravo": 100, "charlie": 100, "delta": 100})
        self.assertEqual(fields["properties"]["battery_profile"]["default"], "heavy")
        text = (ROOT / "m4Commands.py").read_text(encoding="utf-8-sig")
        self.assertIn("from nms_battery_api import router as battery_router", text)
        self.assertIn("router.include_router(battery_router)", text)


    def test_four_robots_one_batch_one_write_and_one_timestamp(self):
        robots = [A, B, "twin-scout-charlie", "twin-scout-delta"]
        self.manifest["initial_positions"] = [{"scanner": r, "pose_required": False} for r in robots]
        self.accepted({r: 80 for r in robots})
        self.now = T1
        with patch.object(self.store, "_write", wraps=self.store._write) as write:
            response = self.batch([["alpha", 75, False], [B, 100, True],
                                   ["charlie", 79, False], ["delta", 74, False]])
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(write.call_count, 1)
        result = response.json()
        self.assertEqual(result["experiment_id"], "BatteryTrial")
        self.assertEqual(result["session_id"], "default")
        self.assertEqual(result["measured_at"], T1)
        self.assertEqual([r["scanner"] for r in result["results"]], robots)
        self.assertEqual([r["rate_updated"] for r in result["results"]], [True, False, False, True])
        data = json.loads(self.path.read_text(encoding="utf-8"))
        self.assertEqual({r["measured_at"] for r in data["active"]["readings"].values()}, {T1})
        self.assertEqual(result["results"][1]["rate_percent_per_hour"], 6.25)

    def test_bad_later_reading_rolls_back_entire_batch_including_learned_rate(self):
        self.accepted({A: 80, B: 70})
        self.now = T1
        before = self.path.read_bytes()
        # Alpha would learn 5 pp/h, but Bravo's increase is invalid without reset.
        with patch.object(self.store, "_write", wraps=self.store._write) as write:
            response = self.batch([["alpha", 75, False], ["bravo", 90, False]])
            self.assertEqual(response.status_code, 422, response.text)
            write.assert_not_called()
        self.assertEqual(self.path.read_bytes(), before)
        self.assertFalse(self.lock.held)

    def test_duplicate_aliases_and_malformed_batches_do_not_write(self):
        self.accepted({A: 80, B: 70})
        self.now = T1
        before = self.path.read_bytes()
        for readings in ([], [["alpha", 75, False], [A, 74, False]],
                         [["alpha", 75]], [["alpha", 75, False, T0]],
                         [["alpha", 75, False], ["bravo", 101, False]],
                         [["alpha", 75, False], ["bravo", 65, "false"]],
                         {"registration_uid": self.uid, "percent": 75}):
            with self.subTest(readings=readings):
                self.assertEqual(self.batch(readings).status_code, 422)
                self.assertEqual(self.path.read_bytes(), before)

    def test_current_registry_cannot_update_old_baseline(self):
        self.accepted({A: 80})
        self.now = T1
        before = self.path.read_bytes()
        self.registry.rows[0][1]["registration_uid"] = "new-current-experiment"
        self.assertEqual(self.update(75).status_code, 422)
        self.assertEqual(self.path.read_bytes(), before)

    def test_omitted_robot_reading_and_rate_remain_unchanged(self):
        self.accepted({A: 80, B: 70})
        before = json.loads(self.path.read_text(encoding="utf-8"))
        self.now = T1
        self.assertEqual(self.update(75, scanner="alpha").status_code, 200)
        after = json.loads(self.path.read_text(encoding="utf-8"))
        self.assertEqual(before["active"]["readings"][B], after["active"]["readings"][B])
        self.assertEqual(before["rates"].get(B), after["rates"].get(B))


if __name__ == "__main__":
    unittest.main(verbosity=2)
