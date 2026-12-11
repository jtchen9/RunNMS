"""Offline check: python testSM/testBattery/step1_check.py. No NMS/robot required."""
import json
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools.battery.nms_battery import BatteryStore

T0 = "2026-12-08-08:00:00"
T1 = "2026-12-08-09:00:00"
T2 = "2026-12-08-10:00:00"


class BatteryStep1(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "robot_battery.json"
        self.store = BatteryStore(self.path)

    def start(self, values=None, profile="heavy"):
        self.store.begin("run1", ["alpha", "bravo"], values, profile=profile, now=T0)

    def test_read_without_file_has_no_side_effect(self):
        self.assertIsNone(self.store.estimate("run1", "alpha", now=T0))
        self.assertFalse(self.path.exists())

    def test_optional_initial_readings(self):
        self.start({"alpha": 80})
        self.assertIsNone(self.store.estimate("run1", "bravo", now=T1))
        self.assertAlmostEqual(self.store.estimate("run1", "alpha", now=T1)["estimated_percent"], 73.75)

    def test_heavy_default(self):
        self.start({"alpha": 100})
        self.assertEqual(self.store.estimate("run1", "alpha", now=T0),
                         {"estimated_percent": 100, "estimated_remaining_minutes": 960})

    def test_light_default(self):
        self.start({"alpha": 100}, "light")
        self.assertAlmostEqual(self.store.estimate("run1", "alpha", now=T0)["estimated_remaining_minutes"], 1260)

    def test_measured_rate_uses_actual_readings(self):
        self.start({"alpha": 80})
        result = self.store.update("run1", "alpha", 70, now=T2)
        self.assertEqual(result, {"rate_updated": True, "rate_percent_per_hour": 5})
        self.assertEqual(self.store.estimate("run1", "alpha", now=T2),
                         {"estimated_percent": 70, "estimated_remaining_minutes": 840})

    def test_first_late_reading_establishes_baseline(self):
        self.start()
        result = self.store.update("run1", "bravo", 60, now=T1)
        self.assertFalse(result["rate_updated"])
        self.assertEqual(self.store.estimate("run1", "bravo", now=T1)["estimated_percent"], 60)

    def test_reset_lower_reading_does_not_learn(self):
        self.start({"alpha": 80})
        result = self.store.update("run1", "alpha", 30, reset_baseline=True, now=T1)
        self.assertFalse(result["rate_updated"])
        self.assertEqual(result["rate_percent_per_hour"], 6.25)
        result = self.store.update("run1", "alpha", 25, now=T2)
        self.assertEqual(result["rate_percent_per_hour"], 5)

    def test_reset_preserves_previously_learned_rate(self):
        self.start({"alpha": 80})
        self.store.update("run1", "alpha", 75, now=T1)
        result = self.store.update("run1", "alpha", 100, reset_baseline=True, now=T2)
        self.assertEqual(result, {"rate_updated": False, "rate_percent_per_hour": 5})

    def test_increase_requires_reset_and_preserves_file(self):
        self.start({"alpha": 80})
        before = self.path.read_bytes()
        with self.assertRaises(ValueError):
            self.store.update("run1", "alpha", 90, now=T1)
        self.assertEqual(self.path.read_bytes(), before)

    def test_equal_reading_keeps_positive_default(self):
        self.start({"alpha": 80})
        result = self.store.update("run1", "alpha", 80, now=T1)
        self.assertFalse(result["rate_updated"])
        self.assertEqual(result["rate_percent_per_hour"], 6.25)

    def test_reopen_persists_reading_and_rate(self):
        self.start({"alpha": 80})
        self.store.update("run1", "alpha", 75, now=T1)
        reopened = BatteryStore(self.path)
        self.assertEqual(reopened.estimate("run1", "alpha", now=T2)["estimated_percent"], 70)

    def test_new_registration_clears_readings_retains_rates(self):
        self.start({"alpha": 80})
        self.store.update("run1", "alpha", 75, now=T1)
        self.store.begin("run2", ["alpha"], now=T2)
        self.assertIsNone(self.store.estimate("run2", "alpha", now=T2))
        self.assertIsNone(self.store.estimate("run1", "alpha", now=T2))
        result = self.store.update("run2", "alpha", 90, now=T2)
        self.assertEqual(result["rate_percent_per_hour"], 5)

    def test_profile_rates_are_separate(self):
        self.start({"alpha": 80})
        self.store.update("run1", "alpha", 75, now=T1)
        self.store.begin("run2", ["alpha"], {"alpha": 100}, profile="light", now=T2)
        self.assertAlmostEqual(self.store.estimate("run2", "alpha", now=T2)["estimated_remaining_minutes"], 1260)

    def test_old_or_unknown_registration_cannot_update(self):
        self.start({"alpha": 80})
        with self.assertRaises(ValueError):
            self.store.update("run0", "alpha", 70, now=T1)
        with self.assertRaises(ValueError):
            self.store.update("run1", "charlie", 70, now=T1)
        self.assertIsNone(self.store.estimate(None, "alpha", now=T1))

    def test_duplicate_initialization_does_not_reset_reading(self):
        self.start({"alpha": 80})
        with self.assertRaises(ValueError):
            self.store.begin("run1", ["alpha"], {"alpha": 100}, now=T1)
        self.assertEqual(self.store.estimate("run1", "alpha", now=T0)["estimated_percent"], 80)

    def test_depleted_battery_clamps_both_fields_to_zero(self):
        self.start({"alpha": 1})
        self.assertEqual(self.store.estimate("run1", "alpha", now=T1),
                         {"estimated_percent": 0, "estimated_remaining_minutes": 0})

    def test_invalid_percentages_do_not_create_file(self):
        for bad in [-1, 101, float("nan"), float("inf"), True, "80", None]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.start({"alpha": bad})
            self.assertFalse(self.path.exists())

    def test_invalid_times_do_not_modify_baseline(self):
        self.start({"alpha": 80})
        for stamp in [T0, "2026-12-08-07:59:59", "2026-12-08T09:00:00Z"]:
            with self.subTest(stamp=stamp), self.assertRaises(ValueError):
                self.store.update("run1", "alpha", 70, now=stamp)
        self.assertIsNone(self.store.estimate("run1", "alpha", now="2026-12-08-07:59:59"))

    def test_bad_initial_robot_or_profile(self):
        with self.assertRaises(ValueError):
            self.start({"charlie": 100})
        with self.assertRaises(ValueError):
            self.start(profile="unknown")
        self.assertFalse(self.path.exists())

    def test_corrupted_json_is_not_overwritten(self):
        self.path.write_text('{bad json', encoding="utf-8")
        with self.assertRaises(ValueError):
            self.start({"alpha": 80})
        self.assertEqual(self.path.read_text(encoding="utf-8"), '{bad json')

    def test_failed_replace_keeps_previous_file(self):
        self.start({"alpha": 80})
        before = self.path.read_bytes()
        with patch("tools.battery.nms_battery.os.replace", side_effect=OSError("disk unavailable")):
            with self.assertRaises(OSError):
                self.store.update("run1", "alpha", 70, now=T1)
        self.assertEqual(self.path.read_bytes(), before)
        self.assertEqual(list(self.path.parent.glob("*.tmp")), [])

    def test_concurrent_writes_to_different_robots_are_retained(self):
        self.start({"alpha": 80, "bravo": 90})
        def update(robot):
            return BatteryStore(self.path).update("run1", robot, 70, now=T1)
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(update, ["alpha", "bravo"]))
        for robot in ["alpha", "bravo"]:
            self.assertEqual(self.store.estimate("run1", robot, now=T1)["estimated_percent"], 70)

    def test_percentage_threshold_not_rounded_before_delivery(self):
        self.start({"alpha": 26.249})
        payload = self.store.estimate("run1", "alpha", now=T1)
        self.assertLess(payload["estimated_percent"], 20)
        self.assertEqual(set(payload), {"estimated_percent", "estimated_remaining_minutes"})
        json.dumps(payload, allow_nan=False)

    def test_one_point_drop_updates_level_but_not_rate(self):
        self.start({"alpha": 80})
        result = self.store.update("run1", "alpha", 79, now=T1)
        self.assertEqual(result, {"rate_updated": False, "rate_percent_per_hour": 6.25})
        self.assertEqual(self.store.estimate("run1", "alpha", now=T1)["estimated_percent"], 79)

    def test_small_drops_accumulate_across_restart(self):
        self.start({"alpha": 80})
        self.store.update("run1", "alpha", 79, now="2026-12-08-08:15:00")
        reopened = BatteryStore(self.path)
        result = reopened.update("run1", "alpha", 76, now="2026-12-08-08:45:00")
        self.assertFalse(result["rate_updated"])
        result = reopened.update("run1", "alpha", 75, now=T1)
        # 5 points over the full hour, not 1 point over the final 15 minutes.
        self.assertEqual(result, {"rate_updated": True, "rate_percent_per_hour": 5})

    def test_just_below_threshold_does_not_learn(self):
        self.start({"alpha": 80})
        result = self.store.update("run1", "alpha", 75.01, now=T1)
        self.assertFalse(result["rate_updated"])

    def test_successful_learning_starts_next_rate_interval(self):
        self.start({"alpha": 80})
        self.store.update("run1", "alpha", 75, now=T1)
        result = self.store.update("run1", "alpha", 74, now=T2)
        self.assertEqual(result, {"rate_updated": False, "rate_percent_per_hour": 5})
        result = self.store.update("run1", "alpha", 70, now="2026-12-08-11:00:00")
        self.assertEqual(result, {"rate_updated": True, "rate_percent_per_hour": 2.5})

    def test_reset_discards_accumulated_consumption(self):
        self.start({"alpha": 80})
        self.store.update("run1", "alpha", 76, now=T1)
        self.store.update("run1", "alpha", 50, reset_baseline=True, now=T2)
        result = self.store.update("run1", "alpha", 49, now="2026-12-08-11:00:00")
        self.assertEqual(result, {"rate_updated": False, "rate_percent_per_hour": 6.25})

    def test_equal_reading_does_not_advance_rate_baseline(self):
        self.start({"alpha": 80})
        self.store.update("run1", "alpha", 80, now=T1)
        result = self.store.update("run1", "alpha", 75, now=T2)
        self.assertEqual(result, {"rate_updated": True, "rate_percent_per_hour": 2.5})


if __name__ == "__main__":
    unittest.main(verbosity=2)
