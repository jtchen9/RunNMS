"""Offline regression tests; standard library only, no Redis or virtualenv.

Run from the repo root: python tests/test_site_location_policy.py
Only the policy and registration function are compiled from the actual source;
this avoids importing config's Redis clients and NMS service startup code.
"""
import ast
import importlib.util
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
ROBOTS = ("twin-scout-alpha", "twin-scout-julia")


def load_definitions(path, names, namespace):
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    nodes = [node for node in tree.body
             if (isinstance(node, ast.FunctionDef) and node.name in names)
             or (isinstance(node, ast.Assign) and any(
                 isinstance(t, ast.Name) and t.id in names for t in node.targets))]
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), namespace)


class HttpError(Exception):
    def __init__(self, status_code, detail):
        self.status_code, self.detail = status_code, detail
        super().__init__(detail)


class SiteLocationTests(unittest.TestCase):
    def setUp(self):
        self.config = types.ModuleType("config")
        self.config.NMS_LAN_SITE = "DemoRoom"
        self.config.NMS_NAME = "DemoRoom"
        load_definitions(ROOT / "config.py",
                         {"SITE_LOCATION_REQUIRED", "site_location_required"},
                         self.config.__dict__)
        self.registry = types.ModuleType("m1Registry")
        self.registry.require_whitelisted = Mock()
        self.registry.whitelist_meta_get = Mock(side_effect=AssertionError("Robot policy must not be read"))
        self.modules = patch.dict(sys.modules, {"config": self.config, "m1Registry": self.registry})
        self.modules.start()
        self.addCleanup(self.modules.stop)
        spec = importlib.util.spec_from_file_location(
            "site_policy_under_test", ROOT / "tools/preparation/nms_preparation_policy.py")
        self.policy = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.policy)
        self.env = dict(config=self.config, Dict=dict, Any=object, RegisterReq=object,
                        HTTPException=HttpError, S0_IDLE="s0idle", S7_STOPPED="s7stopped",
                        m8mobility=types.SimpleNamespace(_get_state=Mock(return_value="s0idle")))
        for name in ("_save_registration_mobility_report", "_mark_mobility_not_ready",
                     "_ensure_mobility_assets_ready", "_activate_mobility_after_registration"):
            self.env[name] = Mock()
        self.env["_s3_solve_true_location"] = Mock(return_value={"location_ok": True})
        self.env["_pose_is_in_free_space"] = Mock(return_value=(True, ""))
        self.env["_load_stop"] = Mock(return_value={"stop": False})
        load_definitions(ROOT / "m1Registry.py", {"_process_registration_mobility"}, self.env)

    def register(self, robot, old_flag, report=None):
        return self.env["_process_registration_mobility"](
            robot, {"mobility_pose_required_on_register": old_flag},
            types.SimpleNamespace(mobility_report_at_registration=report), "test-time")

    def manifest(self, xy=None, action="scan.once"):
        return {"initial_positions": [dict(scanner=r, x_m=xy, y_m=xy) for r in ROBOTS],
                "commands": [dict(scanner=r, category="scan", action=action, row_number=i+1)
                             for i, r in enumerate(ROBOTS)]}

    def test_registration_uses_site_for_both_robots_despite_old_flags(self):
        for site in ("DemoRoom", "TinyHome", "SharedOffice"):
            self.config.NMS_LAN_SITE = site
            for robot in ROBOTS:
                for flag in (True, False):
                    with self.subTest(site=site, robot=robot, old_flag=flag):
                        if site == "DemoRoom":
                            with self.assertRaises(HttpError) as caught:
                                self.register(robot, flag)
                            self.assertEqual(caught.exception.status_code, 409)
                        else:
                            result = self.register(robot, flag)
                            self.assertFalse(result["pose_required"])
                            self.assertFalse(result["mobility_ready"])
                            self.env["_mark_mobility_not_ready"].assert_called_with(
                                robot, "pose waived at registration", stop_experiment=False)
        self.env["_ensure_mobility_assets_ready"].assert_not_called()
        self.env["_s3_solve_true_location"].assert_not_called()

    def test_demoroom_still_solves_and_checks_pose(self):
        for robot in ROBOTS:
            result = self.register(robot, False, {"tags": []})
            self.assertTrue(result["pose_required"])
            self.assertTrue(result["mobility_ready"])
        self.assertEqual(self.env["_ensure_mobility_assets_ready"].call_count, 2)
        self.assertEqual(self.env["_pose_is_in_free_space"].call_count, 2)
        self.env["_s3_solve_true_location"].return_value = {"location_ok": False, "detail": "no tags"}
        with self.assertRaises(HttpError):
            self.register(ROBOTS[0], False, {})
        self.env["_s3_solve_true_location"].return_value = {"location_ok": True}
        self.env["_pose_is_in_free_space"].return_value = (False, "restricted")
        with self.assertRaises(HttpError):
            self.register(ROBOTS[0], False, {})

    def test_preparation_without_coordinates_only_at_nonmobility_sites(self):
        for site in ("DemoRoom", "TinyHome", "SharedOffice"):
            self.config.NMS_LAN_SITE = site
            with self.subTest(site=site):
                if site == "DemoRoom":
                    with self.assertRaisesRegex(ValueError, "site DemoRoom"):
                        self.policy.apply_policy(self.manifest())
                else:
                    manifest = self.policy.apply_policy(self.manifest())
                    self.assertEqual(self.policy.mobility_positions(manifest), [])
                    self.policy.check_policy_unchanged(manifest)
        self.registry.whitelist_meta_get.assert_not_called()
        self.registry.require_whitelisted.assert_any_call(ROBOTS[0])
        self.registry.require_whitelisted.assert_any_call(ROBOTS[1])

    def test_demoroom_preparation_keeps_both_robots(self):
        manifest = self.policy.apply_policy(self.manifest(xy=2.0))
        self.assertEqual(len(self.policy.mobility_positions(manifest)), 2)
        self.policy.check_policy_unchanged(manifest)

    def test_mobility_script_still_rejected_at_nonmobility_sites(self):
        for site in ("TinyHome", "SharedOffice"):
            self.config.NMS_LAN_SITE = site
            with self.subTest(site=site), self.assertRaisesRegex(ValueError, "mobility commands are not allowed"):
                self.policy.apply_policy(self.manifest(xy=2.0, action="mobility.move"))

    def test_changed_site_requirement_invalidates_existing_preparation(self):
        manifest = self.policy.apply_policy(self.manifest(xy=2.0))
        self.config.NMS_LAN_SITE = "TinyHome"
        with self.assertRaisesRegex(ValueError, "Site preparation policy changed"):
            self.policy.check_policy_unchanged(manifest)
        waived = self.policy.apply_policy(self.manifest())
        self.config.NMS_LAN_SITE = "DemoRoom"
        with self.assertRaisesRegex(ValueError, "Site preparation policy changed"):
            self.policy.check_policy_unchanged(waived)

    def test_physical_site_controls_policy_during_transitional_reporting(self):
        self.config.NMS_NAME = "DemoRoom"
        self.config.NMS_LAN_SITE = "TinyHome"
        self.assertFalse(self.policy.pose_required(ROBOTS[0]))
        self.config.NMS_NAME = "SharedOffice"
        self.config.NMS_LAN_SITE = "DemoRoom"
        self.assertTrue(self.policy.pose_required(ROBOTS[1]))

    def test_unknown_site_does_not_silently_waive_location(self):
        self.config.NMS_LAN_SITE = "Typo"
        with self.assertRaises(KeyError):
            self.policy.pose_required(ROBOTS[0])


if __name__ == "__main__":
    unittest.main(verbosity=2)
