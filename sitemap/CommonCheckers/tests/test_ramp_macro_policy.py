from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path


COMMON_DIR = Path(__file__).resolve().parents[1]
SITE_DIR = COMMON_DIR.parent / "DemoRoom"
if str(COMMON_DIR) not in sys.path:
    sys.path.insert(0, str(COMMON_DIR))

from checker.static_safety_core import (  # noqa: E402
    macro_planned_pose,
    macro_planned_pose_from_current,
    macro_start_pose_issues,
    ramp_restriction_movement_issues,
)


class RampMacroPolicyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.policy = json.loads(
            (SITE_DIR / "script_authoring" / "config" / "macro_policy.json")
            .read_text(encoding="utf-8")
        )
        cls.in2out = cls.policy["macros"]["mobility.in2out"]
        cls.out2in = cls.policy["macros"]["mobility.out2in"]

    def test_authoritative_geometry_and_profiles(self) -> None:
        restriction = self.policy["ramp_geometry"]["restriction_zone"]
        self.assertEqual(
            (
                restriction["x_min_m"],
                restriction["x_max_m"],
                restriction["y_min_m"],
                restriction["y_max_m"],
            ),
            (8.6, 9.599, 4.6, 5.999),
        )
        self.assertEqual((self.in2out["start_x_m"], self.in2out["start_y_m"]), (9.1, 4.249))
        self.assertEqual((self.out2in["start_x_m"], self.out2in["start_y_m"]), (9.1, 6.35))
        self.assertEqual(self.in2out["move_profile"], "bump_crossing_up")
        self.assertEqual(self.out2in["move_profile"], "bump_crossing_down")
        self.assertEqual(self.in2out["launch_constant"], "IN2OUT")
        self.assertEqual(self.out2in["launch_constant"], "OUT2IN")
        self.assertEqual(self.in2out["distance_m"], 2.15)
        self.assertEqual(self.out2in["distance_m"], 2.15)

    def test_preflight_requires_new_launch_and_runtime_checks_both_axes(self) -> None:
        for cfg in (self.in2out, self.out2in):
            exact = {"x_m": 9.1, "y_m": cfg["start_y_m"], "heading_deg": 0.0}
            self.assertEqual(macro_start_pose_issues(exact, cfg), [])
            for y_error in (-0.3, 0.3):
                offset = {**exact, "x_m": 9.3, "y_m": exact["y_m"] + y_error}
                self.assertTrue(macro_start_pose_issues(offset, cfg))
                self.assertEqual(macro_start_pose_issues(offset, cfg, runtime=True), [])
            for x in (8.899, 9.301):
                self.assertTrue(macro_start_pose_issues({**exact, "x_m": x}, cfg, runtime=True))
            for y_error in (-0.301, 0.301):
                outside_y = {**exact, "y_m": exact["y_m"] + y_error}
                self.assertTrue(macro_start_pose_issues(outside_y, cfg, runtime=True))
            for bad_tolerance in (-0.1, float("nan"), float("inf")):
                for key in ("runtime_tolerance_x_m", "runtime_tolerance_y_m"):
                    issues = macro_start_pose_issues(exact, {**cfg, key: bad_tolerance}, runtime=True)
                    self.assertEqual(issues[0]["code"], "MACRO_CONFIG_BAD_RUNTIME_TOLERANCE")
            missing_y = {k: v for k, v in cfg.items() if k != "runtime_tolerance_y_m"}
            self.assertTrue(macro_start_pose_issues(exact, missing_y, runtime=True))
            for bad_y in (float("nan"), float("inf")):
                self.assertTrue(macro_start_pose_issues({**exact, "y_m": bad_y}, cfg, runtime=True))

    def test_destinations_unchanged_and_relative_crossing_gains_15cm(self) -> None:
        for cfg, old_start_y, target_y, sign in (
            (self.in2out, 4.399, 6.399, 1),
            (self.out2in, 6.2, 4.2, -1),
        ):
            fixed = macro_planned_pose(cfg)
            self.assertAlmostEqual(cfg["start_y_m"], old_start_y - sign * 0.15)
            self.assertAlmostEqual(fixed["x_m"], 9.1)
            self.assertAlmostEqual(fixed["y_m"], target_y)
            current = {"x_m": 9.15, "y_m": cfg["start_y_m"] - 0.227, "heading_deg": 180.0}
            relative = macro_planned_pose_from_current(current, cfg)
            self.assertAlmostEqual(relative["x_m"], current["x_m"])
            self.assertAlmostEqual(relative["y_m"] - current["y_m"], sign * 2.15)

    def test_script_constants_resolve_to_new_launch_points(self) -> None:
        from checker.reserved_location_rules import resolve_reserved_launch_locations
        from checker.macro_rules import check_macro_and_bump_rules
        from checker.script_model import ScriptRow, InitialPose

        for action, cfg in self.policy["macros"].items():
            token = cfg["launch_constant"]
            rows = [
                ScriptRow(2, "robot", 180, "mobility", "mobility.move", {"x_m": token, "y_m": token}),
                ScriptRow(3, "robot", 360, "mobility", action, {}),
            ]
            resolved, issues, count = resolve_reserved_launch_locations(rows, self.policy)
            self.assertEqual(issues, [])
            self.assertEqual(count, 1)
            self.assertEqual(resolved[0].args, {"x_m": cfg["start_x_m"], "y_m": cfg["start_y_m"]})
            poses = {"robot": InitialPose(2, "robot", 9.1, cfg["start_y_m"], 0, 0.2, 10)}
            self.assertEqual(check_macro_and_bump_rules(resolved, poses, self.policy), [])
            # Rechecking the numeric CSV remains valid after normalization.
            self.assertEqual(resolve_reserved_launch_locations(resolved, self.policy)[1], [])

    def test_normal_movement_cannot_enter_zone(self) -> None:
        issues = ramp_restriction_movement_issues(
            {"x_m": 8.0, "y_m": 4.8},
            {"x_m": 9.0, "y_m": 4.8},
            self.policy,
        )
        self.assertEqual(issues[0]["code"], "NORMAL_MOVE_ENTERS_RAMP_ZONE")

    def test_normal_movement_may_exit_landing_buffer_away_from_core(self) -> None:
        issues = ramp_restriction_movement_issues(
            {"x_m": 9.1, "y_m": 5.98},
            {"x_m": 10.0, "y_m": 6.4},
            self.policy,
        )
        self.assertEqual(issues, [])

    def test_normal_exit_may_not_cross_core(self) -> None:
        issues = ramp_restriction_movement_issues(
            {"x_m": 9.1, "y_m": 5.98},
            {"x_m": 9.1, "y_m": 4.0},
            self.policy,
        )
        self.assertEqual(issues[0]["code"], "NORMAL_MOVE_EXIT_CROSSES_BUMP_CORE")


if __name__ == "__main__":
    unittest.main(verbosity=2)
