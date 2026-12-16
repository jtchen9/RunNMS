"""Offline tests: python tests/test_site_mobility_assets.py (no venv/Redis)."""
import ast
import asyncio
from contextlib import nullcontext
import json
from pathlib import Path
import shutil
import socket
import sys
import tempfile
import types
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]


def function(path, name, namespace):
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    node = next(n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name == name)
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), namespace)
    return namespace[name]


class MobilityAssetsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.source = (ROOT / "config.py").read_text(encoding="utf-8-sig")

    def load_config(self, hostname, forbid_reads=False):
        fake_redis = types.ModuleType("redis")
        fake_redis.Redis = Mock()
        config = types.ModuleType("config")
        config.__file__ = str(self.root / "config.py")
        # Execute the full real config, but never create its bundle directory or
        # connect to Redis. The temporary root has no site assets unless supplied.
        with patch.dict(sys.modules, {"redis": fake_redis}), \
             patch.object(socket, "gethostname", return_value=hostname), \
             patch.object(Path, "mkdir"), \
             (patch.object(Path, "open", side_effect=AssertionError("Unexpected asset read"))
              if forbid_reads else nullcontext()):
            exec(compile(self.source, str(ROOT / "config.py"), "exec"), config.__dict__)
        return config

    def install_demoroom(self):
        source = ROOT / "sitemap/DemoRoom/script_authoring/config"
        dest = self.root / "sitemap/DemoRoom/script_authoring/config"
        dest.mkdir(parents=True)
        for name in ("safety_policy.json", "macro_policy.json"):
            shutil.copyfile(source / name, dest / name)
        return dest

    def test_nonmobility_config_imports_without_any_site_files(self):
        for hostname, site in (("JT-Home", "TinyHome"), ("JT-Office", "SharedOffice")):
            with self.subTest(site=site):
                config = self.load_config(hostname, forbid_reads=True)
                self.assertEqual(config.MOBILITY_SITE_NAME, site)
                self.assertEqual(config.mobility_site_dir(), self.root / "sitemap" / site)
                self.assertIsNone(config.MOBILITY_ROBOT_RESTRICT_RADIUS_M)
                self.assertEqual(config.MOBILITY_BUMP_CROSSING_MACROS, {})

    def test_demoroom_import_keeps_real_policy_values(self):
        dest = self.install_demoroom()
        config = self.load_config("JT-Lab")
        safety = json.loads((dest / "safety_policy.json").read_text())
        macros = json.loads((dest / "macro_policy.json").read_text())
        self.assertEqual(config.MOBILITY_ROBOT_RESTRICT_RADIUS_M, float(safety["robot_safety_radius_m"]))
        self.assertEqual(config.MOBILITY_BUMP_CROSSING_MACROS, macros["macros"])

    def test_demoroom_missing_policy_still_fails(self):
        with self.assertRaises(FileNotFoundError):
            self.load_config("JT-Lab")

    def test_disabled_policy_requests_fail_before_file_reads(self):
        for host in ("JT-Home", "JT-Office"):
            config = self.load_config(host)
            with patch.object(Path, "open", side_effect=AssertionError("Unexpected read")):
                for loader in (config.load_mobility_safety_policy, config.load_mobility_macro_policy):
                    with self.assertRaisesRegex(RuntimeError, "Mobility is not enabled"):
                        loader()

    def test_disabled_map_request_fails_before_file_or_redis_access(self):
        for host in ("JT-Home", "JT-Office"):
            config = self.load_config(host)
            load = function(ROOT / "m8mobility_map.py", "_load_site_config",
                            dict(config=config, Dict=dict, Any=object, Path=Path, json=json))
            with patch.object(Path, "exists", side_effect=AssertionError("Unexpected map access")):
                with self.assertRaisesRegex(RuntimeError, "Mobility is not enabled"):
                    load()

    def test_disabled_worker_returns_without_polling_queues(self):
        for host in ("JT-Home", "JT-Office"):
            config = self.load_config(host)
            loop = function(ROOT / "m8mobility.py", "_mobility_loop", dict(config=config))
            asyncio.run(loop())  # No utility, Redis or timer dependencies needed.


if __name__ == "__main__":
    unittest.main(verbosity=2)
