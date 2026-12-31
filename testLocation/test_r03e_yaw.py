"""Offline tests. Run from the RunNMS root with python -m unittest testLocation.test_r03e_yaw."""
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from robot_location_helper import api, component_preparation as cp, config

MAP = Path(__file__).resolve().parents[1] / "sitemap/DemoRoom/tag_location.txt"


def rear(d36, a36, y36, d37, a37, y37):
    return [dict(id=i, camera_role="rear", camera_offset_deg=180.,
                 camera_forward_offset_m=-.075, distance_m=d,
                 angle_deg_cw=a, yaw_deg=y, bearing_robot_deg_ccw=180-a)
            for i, d, a, y in [(36, d36, a36, y36), (37, d37, a37, y37)]]


class R03E(unittest.TestCase):
    def test_bravo_rear_pair(self):
        # December 29, 21:51:19 and 21:51:26. No position prior.
        for tags, peak in [
            (rear(2.817, 22.1072, 43.1439, 1.7058, 12.9574, 33.5795), .07304),
            (rear(2.8224, 22.1247, 42.9399, 1.7061, 12.9765, 33.5712), .07207),
        ]:
            before = deepcopy(tags)
            result = api.solve_guarded_location(tags, tag_map_path=MAP)
            self.assertTrue(result["location_ok"])
            self.assertEqual(tags, before)
            g = result["geometry_guard"]["initial"]
            self.assertIsNone(g["max_shift_m"])
            self.assertEqual(g["yaw_probe_count"], 4)
            self.assertAlmostEqual(g["yaw_max_shift_m"], peak, delta=.001)
            for row in result["component_audit"]:
                self.assertAlmostEqual(row["yaw_weight"], 1/(1+(row["yaw_error_deg"]/10)**2))

    def test_admission(self):
        def decide(pred, raw, settings=config.S3_YAW_CONFIG):
            obs = dict(tag_id=36, camera_role="rear", measured=dict(yaw_deg=raw))
            pose = SimpleNamespace(estimated_x_m=1, estimated_y_m=1, estimated_heading_deg=0)
            with patch.object(cp, "predicted_tag_yaw_deg", return_value=pred):
                return cp.resolve_yaw_gtfree(obs, pose, {36:(1,2,30)}, settings)
        self.assertFalse(decide(50,39,config.YAW_CONFIG)["yaw_use"])
        self.assertAlmostEqual(decide(50,40)["yaw_factor"], .5)
        self.assertAlmostEqual(decide(50,-39)["yaw_factor"], 1/2.21)
        self.assertFalse(decide(7,7)["yaw_use"])
        self.assertFalse(decide(45,1)["yaw_use"])
        self.assertFalse(decide(45,None)["yaw_use"])

    def test_probe_failure_and_threshold(self):
        tags = rear(2.817, 22.1072, 43.1439, 1.7058, 12.9574, 33.5795)
        def stub(rows, **kwargs):
            if rows[0]["yaw_deg"] != tags[0]["yaw_deg"]:
                if shift is None:
                    return {"location_ok":False}
                x = shift
            else:
                x = 0.
            return dict(location_ok=True, x_m=x, y_m=0., heading_deg=0.,
                        tags_used=[36,37], diagnostics=dict(sigma_xy_m=[.01,.01]),
                        confidence=dict(warning_codes=[]))
        for shift in (None, .15, .151, float("nan")):
            with patch.object(api, "solve_robot_location", side_effect=stub):
                d = api.solve_guarded_location(tags)
            self.assertEqual(d["location_ok"], shift == .15)
            if shift != .15:
                self.assertTrue(d["stationary_retry_required"])
                self.assertIsNone(d["x_m"])
