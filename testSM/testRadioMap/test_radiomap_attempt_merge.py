"""Offline regression: run this file directly with Python (stdlib only).

Creates tiny, hash-validated source ZIPs and raw site inputs in a temporary
directory. No DataLake credentials, existing fixtures, Excel or robots needed.
"""
from __future__ import annotations

import contextlib
import csv
import dataclasses
import hashlib
import io
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from xml.sax.saxutils import escape
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import build_radiomap_dataset as exporter
import radiomap_export_core as core


def encoded(value):
    return json.dumps(value, sort_keys=True).encode("utf-8")


def write_site(folder):
    folder.mkdir()
    (folder / "Test.svg").write_text('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 10 10"/>', encoding="utf-8")
    (folder / "Grid_Test.csv").write_text("x,y\n1,1\n", encoding="utf-8")
    definition = dict(schema="autolab-static-map-v1", site_id="DemoRoom", map_range="A1:A1",
        cell_size_m="10", origin_cell="A1", origin_x_m="0", origin_y_m="0", x_direction="right",
        y_direction="up", free_fill_rgb="FFFFFF", restricted_fill_rgb="808080", bump_fill_rgb="FFFF00",
        overlap_marker="+", unknown_fill_policy="error", layout_file="Test.svg", grid_file="Grid_Test.csv",
        svg_world_to_root="1,0,0,-1,0,10", map_cell_reference="lower_left")
    rows = ['<row r="1"><c r="A1" s="0"/></row>']
    for n, (key, value) in enumerate(definition.items(), 10):
        cells = ''.join(f'<c r="{col}{n}" t="inlineStr"><is><t>{escape(text)}</t></is></c>'
                        for col, text in (("C", key), ("S", value)))
        rows.append(f'<row r="{n}">{cells}</row>')
    ns = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'
    with zipfile.ZipFile(folder / "Test.xlsm", "w") as z:
        z.writestr("xl/workbook.xml", f'<workbook xmlns="{ns}" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="StaticMap" sheetId="1" r:id="rId1"/></sheets></workbook>')
        z.writestr("xl/_rels/workbook.xml.rels", '<Relationships><Relationship Id="rId1" Target="worksheets/sheet1.xml"/></Relationships>')
        z.writestr("xl/worksheets/sheet1.xml", f'<worksheet xmlns="{ns}"><sheetData>{"".join(rows)}</sheetData></worksheet>')
        z.writestr("xl/styles.xml", f'<styleSheet xmlns="{ns}"><fills><fill><patternFill patternType="solid"><fgColor rgb="FFFFFFFF"/></patternFill></fill></fills><cellXfs><xf fillId="0"/></cellXfs></styleSheet>')


def write_bundle(path, *, version=5, session="default", uid=None, registration=None,
                 signal=-50, checkpoint="2026-12-03-20:02:00", experiment="Survey"):
    uid = uid or f"{session}__v{version:06d}"
    if registration is None:
        registration = f"registration-{session}-{version}"
    ids = dict(site_id="DemoRoom", experiment_id=experiment, session_id=session, session_uid=uid)
    start, when = "2026-12-03-20:00:00", "2026-12-03-20:01:00"
    command_io = io.StringIO(newline="")
    writer = csv.writer(command_io)
    writer.writerow(['scanner', 't_offset_sec', 'category', 'action', 'args_json', 'reentry_robot', 'reentry_xy', '', 'initial_robot', 'initial_xy'])
    writer.writerow(['twin-scout-alpha', 0, 'scan', 'scan.start', '{}', '', '', '', 'twin-scout-alpha', '(1, 1)'])
    command = command_io.getvalue().encode()
    command_hash = hashlib.sha256(command).hexdigest()
    meta = {**ids, "registration_uid": registration, "registration_version": version, "start_at": start,
            "state": "failed", "public_validation": {"script_hash": "sha256:" + command_hash}}
    archive = {**ids, "start_at": start, "saved_through": checkpoint, "partial": True}
    interfaces, entries = [], []
    for n, (band, freq) in enumerate((("2.4g", 2412), ("5g", 5200), ("6g", 6115)), 1):
        bssid = f"aa:bb:cc:dd:ee:{n:02x}"
        interfaces.append(dict(band=band, bssid=bssid, freq_mhz=freq))
        entries.append(dict(bssid=bssid, freq=freq, signal=signal, RSSI_0=signal,
                            RSSI_1=signal-1, normalized_RSSI_0=signal-20, normalized_RSSI_1=signal-21))
    frame = {**ids, "time_local": when, "snapshot": {"time_local": when,
        "experiment": {**ids, "start_at": start, "command_count": 1},
        "robots": [{"robot_id": "twin-scout-alpha", "last_seen": when,
                    "location": {"mode": "estimated", "x": 1, "y": 1}}],
        "aps": [{"ap_id": "AP1", "last_seen": when, "location": {"x": 2, "y": 2}, "interfaces": interfaces}]}}
    # Deliberately reuse the measurement ID and grid point across attempts:
    # neither is a valid reason to collapse independent measurements.
    measurements = [{**ids, "measurement_id": "same-measurement-id", "time_local": when,
                     "raw": {"items": [{"scanner": "twin-scout-alpha", "time": when, "entries": entries}]}}]
    data = {"CommandSheet.csv": command, "registration_meta.json": encoded(meta),
        "session_meta.json": encoded(meta), "archive_meta.json": encoded(archive),
        "summary.json": encoded({**ids, "status": "ok", "source": "dtlake_event"}),
        "frames.json": encoded([frame]), "events.json": encoded([]),
        "measurements.json": encoded(measurements), "preparation_events.jsonl": b""}
    manifest = {**ids, "schema_version": exporter.SOURCE_SCHEMA, "registration_uid": registration,
        "archive_snapshot": archive, "command_csv_path": "CommandSheet.csv", "command_csv_sha256": command_hash,
        "counts": {"frames": 1, "events": 0, "measurements": 1},
        "files": [{"path": name, "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()} for name, raw in data.items()]}
    data["source_manifest.json"] = encoded(manifest)
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        for name, raw in data.items():
            z.writestr(name, raw)
    return manifest


class AttemptMergeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.ws = self.root / "workspace"
        self.ws.mkdir()
        self.site = self.root / "site"
        write_site(self.site)
        self.cfg = exporter.Settings(workspace=self.ws, layout_svg=self.site / "Test.svg",
            static_map_xlsm=self.site / "Test.xlsm", grid_csv=self.site / "Grid_Test.csv",
            output_zip=self.ws / "output" / "dataset.zip", site_id="7b05bca7-3285-508f-82c5-cb7c69765417",
            survey_id="ed510faa-3e8b-4c95-9e2e-0ca89ef36ed8", expected_site="DemoRoom",
            expected_experiment="Survey", survey_title="Attempt selection test",
            layout_assertion="Test site applies to both attempts", ap_ids=("AP1",))

    def bundle(self, name, **kwargs):
        path = self.ws / name
        write_bundle(path, **kwargs)
        return path

    def run_export(self, automatic=False):
        cfg = dataclasses.replace(self.cfg, expected_experiment="") if automatic else self.cfg
        with contextlib.redirect_stdout(io.StringIO()):
            return exporter.build_dataset(cfg, automatic=automatic)

    def assert_rejected(self, message="Duplicate attempt export"):
        with self.assertRaisesRegex(ValueError, message):
            self.run_export()
        self.assertFalse(self.cfg.output_zip.exists())
        self.assertFalse((self.ws / "work").exists())

    def test_v5_and_v7_same_session_preserve_all_readings_and_original_sources(self):
        files = [self.bundle("dataset_source_v5.zip"),
                 self.bundle("dataset_source_v7.zip", version=7, signal=-60)]
        hashes = {p.name: core.digest(p) for p in files}
        result = self.run_export()
        self.assertEqual(result["counts"]["scans"], 2)
        self.assertEqual(result["counts"]["qualified_scans"], 2)
        self.assertEqual(result["counts"]["observed"], 6)
        with zipfile.ZipFile(self.cfg.output_zip) as z:
            manifest = json.loads(z.read("manifest.json"))
            sources = manifest["source_sessions"]
            self.assertEqual({s["original_session_id"] for s in sources}, {"default"})
            self.assertEqual({s["session_uid"] for s in sources}, {"default__v000005", "default__v000007"})
            self.assertEqual({s["source_manifest"]["registration_uid"] for s in sources}, {"registration-default-5", "registration-default-7"})
            self.assertEqual(len({s["source_session_ref"] for s in sources}), 2)
            rows = list(csv.DictReader(io.StringIO(z.read("measurements.csv").decode())))
            self.assertEqual(len({r["grid_id"] for r in rows}), 1)
            self.assertEqual(len({r["scan_id"] for r in rows}), 2)
            self.assertEqual({float(r["RSSI_0"]) for r in rows}, {-50, -60})
            self.assertEqual({float(r["RSSI_1"]) for r in rows}, {-51, -61})
            for source, original in zip(sources, files):
                self.assertEqual(z.read(f"sources/{source['source_session_ref']}/dataset_source.zip"), original.read_bytes())
            for member in manifest["files"]:
                self.assertEqual(hashlib.sha256(z.read(member["path"])).hexdigest(), member["sha256"])
        self.assertEqual(hashes, {p.name: core.digest(p) for p in files})

    def test_automatic_vscode_entry_mode_accepts_two_attempts(self):
        self.bundle("dataset_source_v5.zip")
        self.bundle("dataset_source_v7.zip", version=7)
        self.assertEqual(self.run_export(automatic=True)["counts"]["scans"], 2)
        self.assertTrue((self.ws / "__radiomap_Survey.zip").is_file())

    def test_different_sessions_still_merge(self):
        self.bundle("a.zip", session="original", version=1)
        self.bundle("b.zip", session="makeup", version=1)
        self.assertEqual(self.run_export()["counts"]["scans"], 2)

    def test_identical_zip_with_different_filename_is_rejected(self):
        a = self.bundle("a.zip")
        shutil.copyfile(a, self.ws / "renamed.zip")
        self.assert_rejected()

    def test_two_different_checkpoints_of_same_attempt_are_rejected(self):
        a = self.bundle("partial.zip")
        b = self.bundle("later.zip", signal=-55, checkpoint="2026-12-03-20:03:00")
        self.assertNotEqual(core.digest(a), core.digest(b))
        self.assert_rejected()

    def test_same_uid_with_different_registration_still_rejected(self):
        self.bundle("a.zip")
        self.bundle("b.zip", registration="different-registration")
        self.assert_rejected()

    def test_same_registration_under_different_uid_is_rejected(self):
        self.bundle("a.zip")
        self.bundle("b.zip", version=7, registration="registration-default-5")
        self.assert_rejected()

    def test_same_uid_with_different_session_label_is_rejected(self):
        self.bundle("a.zip")
        self.bundle("b.zip", session="other", uid="default__v000005")
        self.assert_rejected()

    def test_old_exports_without_registration_uid_use_session_uid(self):
        # Missing registration_uid is supported by the existing source validator.
        for version in (5, 7):
            p = self.bundle(f"v{version}.zip", version=version)
            with zipfile.ZipFile(p) as z:
                data = {n: z.read(n) for n in z.namelist()}
            for name in ("source_manifest.json", "session_meta.json", "registration_meta.json"):
                value = json.loads(data[name]); value.pop("registration_uid")
                data[name] = encoded(value)
            m = json.loads(data["source_manifest.json"])
            for item in m["files"]:
                raw = data[item["path"]]
                item.update(bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
            data["source_manifest.json"] = encoded(m)
            with zipfile.ZipFile(p, "w") as z:
                for name, raw in data.items(): z.writestr(name, raw)
        self.assertEqual(self.run_export()["counts"]["scans"], 2)

    def test_wrong_experiment_is_still_rejected(self):
        self.bundle("a.zip")
        self.bundle("b.zip", version=7, experiment="Other")
        self.assert_rejected("site/experiment")

    def test_integrity_checks_still_reject_tampered_bundle(self):
        p = self.bundle("a.zip")
        with zipfile.ZipFile(p) as z:
            data = {n: z.read(n) for n in z.namelist()}
        data["measurements.json"] = b"[]"
        with zipfile.ZipFile(p, "w") as z:
            for name, raw in data.items(): z.writestr(name, raw)
        self.assert_rejected("hash/size mismatch")

    def test_writer_directly_rejects_same_attempt_twice(self):
        p = self.bundle("a.zip")
        manifest, meta, command = exporter.source_bundle(p, self.cfg)
        command_path = self.root / "CommandSheet.csv"
        command_path.write_bytes(command)
        site = self.root / "generated_site"
        exporter.build_site(self.cfg, site)
        spec = core.SessionInput(p, command_path, manifest, meta)
        cfg = core.Settings(sessions=[spec, spec], site_directory=site,
            output_zip=self.cfg.output_zip, survey_id=self.cfg.survey_id,
            survey_title="Direct writer test", expected_experiment="Survey",
            ap_ids=("AP1",), layout_assertion=self.cfg.layout_assertion)
        with self.assertRaisesRegex(ValueError, "Duplicate attempt export"):
            core.export_dataset(cfg)
        self.assertFalse(cfg.output_zip.exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
