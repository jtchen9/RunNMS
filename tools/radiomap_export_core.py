"""Internal dataset writer. Run build_radiomap_dataset.py; stdlib only."""
from __future__ import annotations

import ast
import bisect
import csv
import hashlib
import io
import json
import math
import re
import shutil
import tempfile
import uuid
import zipfile
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path, PurePosixPath

if __package__:
    from .scan_purpose import report_purpose, scan_purpose
else:
    from scan_purpose import report_purpose, scan_purpose

if __package__:
    from . import radiomap_quality as quality
else:
    import radiomap_quality as quality

VERSION = "2.3.0"
METHOD = "scheduled_settling_prior_status_v1"
COLUMNS = "survey_id source_session_ref scan_id robot_id scan_time scan_time_original visit_id grid_id intended_x_m intended_y_m estimated_x_m estimated_y_m estimated_heading_deg location_mode distance_to_target_m interval_kind script_offset_s qualified exclusion_reason qualification_method ap_id radio_id band observation_status rssi_dbm bssid ssid channel_id center_frequency_mhz channel_width_mhz radio_settings_id tx_power_dbm tx_power_mode tx_power_reference radio_metadata_source radio_metadata_time scan_metadata_json observation_metadata_json".split()
BANDS = {"2.4g": ("24G", "2.4GHz"), "5g": ("5G", "5GHz"), "6g": ("6G", "6GHz")}
COLUMNS += ['RSSI_0', 'RSSI_1', 'normalized_RSSI_0', 'normalized_RSSI_1',
            'samples_0', 'samples_1', 'paired_samples', 'normalization_status']


def merge_monitor_records(records):
    """Reassemble bounded upload parts before creating absent-AP observations."""
    ordinary, grouped = [], {}
    for record in records:
        item = record[3]
        meta = item.get('monitor_report') or {}
        rid = meta.get('report_id')
        if not rid:
            ordinary.append(record)
            continue
        key = (item.get('scanner'), rid)
        grouped.setdefault(key, []).append(record)
    for key, pieces in grouped.items():
        report_purpose(piece[3]['monitor_report'] for piece in pieces)
        first = pieces[0]
        parts, part_locations = {}, {}
        expected = first[3]['monitor_report'].get('parts', 1)
        for record in pieces:
            item = record[3]
            meta = item['monitor_report']
            number = meta.get('part', 1)
            if meta.get('parts', 1) != expected:
                raise ValueError('Conflicting monitor part counts')
            if number in parts and canonical(parts[number]['entries']) != canonical(item['entries']):
                raise ValueError('Conflicting duplicate monitor part')
            parts[number] = item
            part_locations[number] = (str(record[1]['measurement_id']), record[2])
        combined = {**first[3], 'entries': [r for n in sorted(parts) for r in parts[n]['entries']]}
        combined['entry_source_locations'] = [
            (*part_locations[n], i) for n in sorted(parts) for i in range(len(parts[n]['entries']))
        ]
        combined['monitor_report'] = {**first[3]['monitor_report'],
            'source_parts': sorted(parts), 'source_measurement_ids': [r[1]['measurement_id'] for r in pieces]}
        if set(parts) != set(range(1, expected + 1)):
            combined['monitor_report']['status'] = 'incomplete_report'
        ordinary.append((*first[:3], combined))
    return ordinary


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def identity(prefix, value):
    return prefix + hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()[:24]


def digest(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def write_json(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8")


def numeric(value):
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (TypeError, ValueError):
        return None


def xy(value):
    if isinstance(value, str):
        value = ast.literal_eval(value)
    if not isinstance(value, (tuple, list)) or len(value) != 2 or any(numeric(v) is None for v in value):
        raise ValueError(f"Invalid coordinate pair: {value!r}")
    return tuple(float(v) for v in value)


def coord_key(point):
    return tuple(round(v, 6) for v in point)


def mac(value):
    value = str(value or "").strip().lower()
    if not re.fullmatch(r"(?:[0-9a-f]{2}:){5}[0-9a-f]{2}", value):
        return ""
    return value


class AttemptSelection:
    """One export per execution attempt, not one per user-facing session ID.

    session_uid already identifies a versioned attempt (e.g. default__v000005).
    Keep it unchanged. Registration identity, when recorded, also prevents two
    checkpoints of one registration from being included under different UIDs.
    """
    def __init__(self):
        self.uids = set()
        self.registrations = set()

    def add(self, metadata, registration_uid=None):
        fields = ("site_id", "experiment_id", "session_uid")
        for field in fields:
            value = metadata.get(field)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"Missing or invalid attempt identity: {field}")
        scope = (metadata["site_id"], metadata["experiment_id"])
        uid_key = (*scope, metadata["session_uid"])
        if registration_uid is not None and (
                not isinstance(registration_uid, str) or not registration_uid.strip()):
            raise ValueError("Invalid registration_uid in attempt identity")
        registration_key = (*scope, registration_uid) if registration_uid is not None else None
        if uid_key in self.uids or (registration_key is not None and registration_key in self.registrations):
            raise ValueError(
                f"Duplicate attempt export: {metadata['session_uid']}. Select exactly one ZIP/checkpoint "
                "per attempt; do not include partial and final exports of the same attempt together.")
        self.uids.add(uid_key)
        if registration_key is not None:
            self.registrations.add(registration_key)


@dataclass
class SessionInput:
    event_zip: Path
    command_csv: Path  # Exact script uploaded for this session (including I/J roster).
    source_manifest: dict = field(default_factory=dict)
    session_meta: dict = field(default_factory=dict)


@dataclass
class Settings:
    sessions: list[SessionInput]
    site_directory: Path
    output_zip: Path
    survey_id: str
    survey_title: str
    expected_site: str = "DemoRoom"
    expected_experiment: str = "RadioMapExportTest"
    ap_ids: tuple = ("AP1", "AP4", "AP5", "AP6")
    timezone_name: str = "Asia/Taipei"
    utc_offset_hours: float = 8
    settling_seconds: float = 45
    max_frame_age_seconds: float = 30
    max_robot_age_seconds: float = 30
    max_ap_age_seconds: float = 60
    max_target_error_m: float = 0.3
    tx_power_mode: str = "unknown"  # Set 'default' only when confirmed by operator.
    layout_assertion: str = ""  # Required: operator confirms site assets apply to every selected session.
    raw_assets: tuple = ()  # (source path, package path), generated by the entry tool.
    # Optional known macro endpoints, keyed by mobility.in2out / mobility.out2in.
    # Without an endpoint, retain scans unassigned until a subsequent mobility.move.
    macro_endpoints: dict = field(default_factory=dict)

    def tz(self):
        try:
            return ZoneInfo(self.timezone_name)
        except ZoneInfoNotFoundError:
            # Windows Python may lack IANA data. Taipei has no DST for these
            # surveys; other zones must install tzdata rather than guess DST.
            if self.timezone_name == "Asia/Taipei" and self.utc_offset_hours == 8:
                return timezone(timedelta(hours=8))
            if self.timezone_name in ("UTC", "Etc/UTC") and self.utc_offset_hours == 0:
                return timezone.utc
            raise ValueError("IANA timezone data unavailable; install tzdata for this site's timezone")

    def time(self, value):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Missing timestamp: {value!r}")
        value = value.strip()
        tz = self.tz()
        for fmt in ("%Y-%m-%d-%H:%M:%S.%f", "%Y-%m-%d-%H:%M:%S"):
            try:
                return datetime.strptime(value, fmt).replace(tzinfo=tz)
            except ValueError:
                pass
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.replace(tzinfo=tz) if parsed.tzinfo is None else parsed.astimezone(tz)


class Archive:
    """Read fixed members without extracting archive-controlled paths."""
    def __init__(self, path):
        self.path = Path(path)
        with zipfile.ZipFile(self.path) as z:
            names = z.namelist()
            if len(names) != len(set(names)):
                raise ValueError(f"Duplicate ZIP member: {path}")
            for name in names:
                p = PurePosixPath(name)
                if p.is_absolute() or ".." in p.parts or "\\" in name:
                    raise ValueError(f"Unsafe ZIP member: {name}")
            self.summary = json.loads(z.read("summary.json"))

    def read(self, name, default=None):
        with zipfile.ZipFile(self.path) as z:
            if name not in z.namelist():
                return default
            return json.loads(z.read(name))

    def preparation(self):
        with zipfile.ZipFile(self.path) as z:
            if "preparation_events.jsonl" not in z.namelist():
                return []
            return [json.loads(line) for line in z.read("preparation_events.jsonl").decode("utf-8-sig").splitlines() if line.strip()]


def load_commands(path, macro_endpoints):
    rows = list(csv.DictReader(io.StringIO(Path(path).read_text(encoding="utf-8-sig"))))
    if not rows or not {"scanner", "t_offset_sec", "action", "args_json", "initial_robot", "initial_xy"} <= set(rows[0]):
        raise ValueError(f"Expected current single-CSV registration columns: {path}")
    roster, commands = {}, defaultdict(list)
    for number, row in enumerate(rows, 2):
        robot, initial = row.get("initial_robot", "").strip(), row.get("initial_xy", "").strip()
        if robot or initial:
            if not robot or not initial or robot in roster:
                raise ValueError(f"Invalid initial roster at CSV row {number}")
            roster[robot] = xy(initial)
        if not row.get("action", "").strip():
            continue
        offset = numeric(row["t_offset_sec"])
        if offset is None or offset < 0:
            raise ValueError(f"Invalid offset at CSV row {number}")
        action = row["action"].strip()
        args = json.loads(row["args_json"] or "{}")
        target = None
        if action in ("mobility.move", "mobility.move2scan"):
            target = xy([args.get("x_m"), args.get("y_m")])
        elif action in macro_endpoints:
            target = xy(macro_endpoints[action])
        commands[row["scanner"].strip()].append({"offset": offset, "action": action, "target": target, "row": number})
    for robot, cmds in commands.items():
        cmds.sort(key=lambda c: (c["offset"], c["row"]))
        if any(c["action"].startswith(("scan.", "mobility.")) for c in cmds) and robot not in roster:
            raise ValueError(f"Missing I/J initial roster for {robot}")
    return roster, commands


def synchronized_visit(monitor, spec, commands, robot, experiment, offset):
    """Resolve delayed moves by original CSV row, never by the next due time."""
    proof = monitor["move2scan"]
    registration = spec.source_manifest.get("registration_uid") or spec.session_meta.get("registration_uid")
    if (not registration or proof["registration_uid"] != registration
            or proof["experiment_id"] != experiment or proof["scanner"] != robot
            or proof["outcome"] not in ("final", "intermediate")
            or not proof["command_id"] or type(proof["attempt"]) is not int or proof["attempt"] < 0):
        raise ValueError("Invalid move2scan acquisition identity")
    command = next((cmd for cmd in commands.get(robot, []) if cmd["row"] == proof["row"]), None)
    if (not command or command["action"] != "mobility.move2scan" or command["offset"] > offset + 1
            or xy(proof["target"]) != command["target"]):
        raise ValueError("move2scan does not match its registered CSV row")
    if not (proof["motion_finished_epoch"] <= monitor["started_epoch"]
            <= monitor["completed_epoch"] <= proof["camera_requested_epoch"]):
        raise ValueError("Invalid move2scan acquisition interval")
    pose = proof["pose"]
    x, y, heading = (numeric(pose[k]) for k in ("x_m", "y_m", "heading_deg"))
    if None in (x, y, heading):
        raise ValueError("Missing measured move2scan pose")
    return command, dict(x=x, y=y, heading_deg=heading, mode="estimated")


def planned_visit(roster, commands, robot, offset):
    target, row, moved_at = roster.get(robot), "initial", None
    scanning = False
    for cmd in commands.get(robot, []):
        if cmd["offset"] > offset:
            break
        action = cmd["action"]
        if action == "scan.start":
            scanning = True
        elif action in ("scan.stop", "system.shutdown"):
            scanning = False
        if action == "system.shutdown":
            target, row, moved_at = None, cmd["row"], cmd["offset"]
        elif action.startswith("mobility.") and action != "mobility.report.location":
            target, row, moved_at = cmd["target"], cmd["row"], cmd["offset"]
        # F/G reminder cells deliberately do not change the robot's location.
    return target, row, moved_at, scanning


def prior_frame(frames, times, when):
    index = bisect.bisect_right(times, when) - 1
    return frames[index] if index >= 0 else None


def prepare_frames(raw_frames, cfg):
    frames = []
    for f in raw_frames:
        snapshot = f["snapshot"]
        # Stored frame buckets are rounded down. A robot's last_seen may reveal
        # a later observation inside that bucket; never leak it into an earlier scan.
        available = cfg.time(snapshot.get("time_local") or f["time_local"])
        frames.append((available, f))
    frames.sort(key=lambda pair: pair[0])
    return [f for _, f in frames], [t for t, _ in frames]


def robot_context(frames, times, when, robot, cfg):
    index = bisect.bisect_right(times, when) - 1
    while index >= 0:
        f = frames[index]
        if (when - times[index]).total_seconds() > cfg.max_frame_age_seconds:
            return None, None, None, "no_recent_prior_frame"
        found = next((r for r in f["snapshot"].get("robots", []) if r.get("robot_id") == robot), None)
        if found:
            seen = cfg.time(found["last_seen"]) if found.get("last_seen") else None
            if seen and seen <= when:
                age = (when - seen).total_seconds()
                return found, f, times[index], "" if age <= cfg.max_robot_age_seconds else "stale_robot_status"
        index -= 1
    return None, None, None, "no_prior_robot_status"


def ap_context(frames, times, when, ap_id, band, cfg):
    index = bisect.bisect_right(times, when) - 1
    while index >= 0:
        if (when - times[index]).total_seconds() > cfg.max_ap_age_seconds:
            break
        ap = next((a for a in frames[index]["snapshot"].get("aps", []) if a.get("ap_id") == ap_id), None)
        if ap and ap.get("last_seen"):
            seen = cfg.time(ap["last_seen"])
            if seen <= when and (when - seen).total_seconds() <= cfg.max_ap_age_seconds:
                interfaces = [i for i in ap.get("interfaces", []) if str(i.get("band", "")).lower() == band and mac(i.get("bssid"))]
                if len(interfaces) > 1:
                    raise ValueError(f"Ambiguous {ap_id}/{band} interfaces at {when}; select the intended BSSID explicitly before export")
                if interfaces:
                    return ap, interfaces[0], seen
        index -= 1
    return None, None, None


def load_site(directory, cfg):
    directory = Path(directory)
    site = json.loads((directory / "site.json").read_text(encoding="utf-8-sig"))
    if site.get("source_site_id") != cfg.expected_site or site.get("timezone") != cfg.timezone_name:
        raise ValueError("Site snapshot identity/timezone differs from export settings")
    uuid.UUID(site["site_id"])
    restriction = json.loads((directory / "restrictions.json").read_text(encoding="utf-8-sig"))
    if restriction.get("coordinate_frame_id") != site.get("coordinate_frame_id"):
        raise ValueError("Restriction and site coordinate frames differ")
    restriction.pop("restriction_version", None)
    restriction["restriction_version"] = identity("restriction_", restriction)
    grid = list(csv.DictReader(io.StringIO((directory / "grid.csv").read_text(encoding="utf-8-sig"))))
    indexed = {}
    ids = set()
    for row in grid:
        point = xy([row["x_m"], row["y_m"]])
        key = coord_key(point)
        if key in indexed or row["grid_id"] in ids:
            raise ValueError("Duplicate grid coordinate or ID")
        if row["scan_target"] not in ("0", "1"):
            raise ValueError("Grid scan_target must be 0 or 1")
        indexed[key] = row
        ids.add(row["grid_id"])
    # Reversion assets by their current bytes, retaining the site's stable ID.
    site["layout"]["layout_version"] = "layout_" + digest(directory / "layout.svg")[:20]
    site["restrictions"]["restriction_version"] = restriction["restriction_version"]
    site["layout"]["path"] = "site/layout.svg"
    site["restrictions"]["path"] = "site/restrictions.json"
    site["grid"]["path"] = "site/grid.csv"
    site["grid"]["grid_version"] = "grid_" + digest(directory / "grid.csv")[:20]
    site["source_provenance"] = {"source": "raw SVG, StaticMap workbook and two-column grid CSV", "assertion": cfg.layout_assertion}
    site.pop("site_version", None)
    site["site_version"] = identity("site_", site)
    return site, grid, indexed, restriction


def normalized_pair_mw(row):
    """Average both normalized antenna means in linear power, regardless of paired_samples."""
    if row.get("normalization_status") != "normalized":
        return None
    try:
        a, b = (float(row["normalized_RSSI_" + i]) for i in "01")
        if not (math.isfinite(a) and math.isfinite(b)):
            return None
        mw = (10 ** (a / 10) + 10 ** (b / 10)) / 2
    except (KeyError, TypeError, ValueError, OverflowError):
        return None
    return mw if math.isfinite(mw) and mw > 0 else None


def coverage_counts(targets, required, covered):
    """Count each target once across all visits, including targets with no visits."""
    complete = partial = empty = 0
    for gid in targets:
        n = sum((gid, rid) in covered for rid in required)
        if not n:
            empty += 1
        elif n == len(required):
            complete += 1
        else:
            partial += 1
    expected = len(targets) * len(required)
    return dict(coverage_basis="normalized-dual-antenna-v1", target_points=len(targets),
                complete_points=complete, partial_points=partial, empty_points=empty,
                makeup_points=partial + empty, expected_grid_radio_pairs=expected,
                covered_grid_radio_pairs=len(covered), missing_grid_radio_pairs=expected - len(covered))


def record_coverage(row, covered, stats):
    if str(row["qualified"]) != "1" or row["observation_status"] != "observed" or not row["grid_id"]:
        return
    if normalized_pair_mw(row) is None:
        stats["rejected_normalized_observations"] += 1
    else:
        stats["accepted_normalized_observations"] += 1
        covered.add((row["grid_id"], row["radio_id"]))


def export_dataset(cfg: Settings):
    """Build one new ZIP. Fail without replacing any existing published output."""
    if (not cfg.expected_experiment or cfg.survey_id != cfg.expected_experiment
            or not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,159}", cfg.survey_id)):
        raise ValueError("Use one URL-safe experiment name as survey_id")
    if not cfg.sessions or not cfg.layout_assertion.strip():
        raise ValueError("Need sessions, and a site/layout applicability assertion")
    if len(cfg.ap_ids) != len(set(cfg.ap_ids)) or not cfg.ap_ids:
        raise ValueError("Expected AP IDs must be nonempty and unique")
    for name in ("settling_seconds", "max_frame_age_seconds", "max_robot_age_seconds", "max_ap_age_seconds", "max_target_error_m"):
        if numeric(getattr(cfg, name)) is None or getattr(cfg, name) < 0:
            raise ValueError(f"Invalid policy value: {name}")
    output = Path(cfg.output_zip)
    if output.exists():
        raise FileExistsError(f"Output already exists: {output}. Use a new path; existing datasets are never overwritten.")
    site, grid, grid_index, restriction = load_site(cfg.site_directory, cfg)
    expected_radios = [(ap, band, f"{ap}_{suffix}", label) for ap in cfg.ap_ids for band, (suffix, label) in BANDS.items()]
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="radiomap_", dir=output.parent) as tmp:
        root = Path(tmp) / "package"
        for name in ("site", "sources", "validation"):
            (root / name).mkdir(parents=True, exist_ok=True)
        for name in ("layout.svg", "grid.csv"):
            shutil.copyfile(Path(cfg.site_directory) / name, root / "site" / name)
        write_json(root / "site/restrictions.json", restriction)
        write_json(root / "site/site.json", site)
        stats = Counter(accepted_normalized_observations=0, rejected_normalized_observations=0)
        reasons = Counter()
        covered = set()
        source_sessions, settings, placements, ap_records = [], {}, {}, {}
        plans = {}
        all_times, selected_attempts, seen_scans = [], AttemptSelection(), {}
        warnings = ["Quality uses scheduled settling and prior status, not execution traces or confirmed stationary intervals.",
                    "Source scan timestamp acquisition semantics are not supplied; preserved as reported.",
                    "Absent expected BSSIDs use invalid with a reason: physical scan scope/completion is not recorded."]
        def keep_file(path, relative):
            destination = root / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, destination)
            return {"name": relative, "sha256": digest(path), "included": True}

        for path, relative in cfg.raw_assets:
            keep_file(path, relative)

        with (root / "measurements.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=COLUMNS)
            writer.writeheader()
            for spec in cfg.sessions:
                archive = Archive(spec.event_zip)
                summary = archive.summary
                if summary.get("status") != "ok" or summary.get("source") != "dtlake_event":
                    raise ValueError(f"Not a valid archived dataset-source export: {spec.event_zip}")
                if summary.get("site_id") != cfg.expected_site or summary.get("experiment_id") != cfg.expected_experiment:
                    raise ValueError("Selected sessions must have the configured site and experiment name")
                session_id, uid = str(summary["session_id"]), summary["session_uid"]
                selected_attempts.add(summary, spec.session_meta.get("registration_uid"))
                session_ref = identity("session_", [cfg.expected_site, cfg.expected_experiment, uid])
                source_dir = "sources/" + session_ref
                sources = [keep_file(spec.event_zip, source_dir + "/dataset_source.zip"), keep_file(spec.command_csv, source_dir + "/CommandSheet.csv")]
                raw_frames = archive.read("frames.json", [])
                for f in raw_frames:
                    experiment = f.get("snapshot", {}).get("experiment") or {}
                    for key, wanted in (("experiment_id", cfg.expected_experiment), ("session_id", session_id)):
                        if experiment.get(key) is not None and str(experiment[key]) != wanted:
                            raise ValueError(f"Frame has conflicting {key}")
                frames, times = prepare_frames(raw_frames, cfg)
                measurements = archive.read("measurements.json", [])
                if not frames:
                    raise ValueError("Dataset source contains no status frames")
                with Path(spec.command_csv).open(encoding="utf-8-sig", newline="") as sheet:
                    plans[session_ref] = quality.planned(sheet)
                roster, commands = load_commands(spec.command_csv, cfg.macro_endpoints)
                command_counts = {f["snapshot"].get("experiment", {}).get("command_count") for f in frames}
                command_counts.discard(None)
                if command_counts and command_counts != {sum(len(c) for c in commands.values())}:
                    raise ValueError("Selected command CSV count differs from recorded experiment command_count")
                schedules = [e for e in archive.preparation() if e.get("event_type") == "schedule_assigned"]
                starts = {cfg.time(e["details"]["start_at"]) for e in schedules}
                if spec.session_meta.get("start_at"):
                    starts.add(cfg.time(spec.session_meta["start_at"]))
                starts.update(cfg.time(f["snapshot"]["experiment"]["start_at"]) for f in frames if f["snapshot"].get("experiment", {}).get("start_at"))
                if len(starts) != 1:
                    raise ValueError("Need one unambiguous preparation-adjusted start time in the selected source")
                start = starts.pop()
                # Check every fresh AP placement; a physical change cannot be silently merged.
                for f, ft in zip(frames, times):
                    for ap in f["snapshot"].get("aps", []):
                        ap_id = ap.get("ap_id")
                        if ap_id not in cfg.ap_ids or not ap.get("last_seen"):
                            continue
                        age = (ft - cfg.time(ap["last_seen"])).total_seconds()
                        if age < -10 or age > cfg.max_ap_age_seconds:
                            continue
                        loc = ap.get("location") or {}
                        pos = tuple(numeric(loc.get(k)) for k in ("x", "y", "z"))
                        if pos[0] is None or pos[1] is None:
                            continue
                        previous = placements.get(ap_id, (None, None, None))
                        if any(a is not None and b is not None and abs(a-b) > 1e-6 for a, b in zip(previous, pos)):
                            raise ValueError(f"AP placement changed for {ap_id}: {previous} vs {pos}; use separate surveys")
                        placements[ap_id] = tuple(b if b is not None else a for a, b in zip(previous, pos))
                        ap_records[ap_id] = ap
                session_scans, source_entry_count = 0, 0
                event_ids = set()
                scan_records = []
                for batch in measurements:
                    for key, wanted in (("site_id", cfg.expected_site), ("experiment_id", cfg.expected_experiment), ("session_uid", uid)):
                        if batch.get(key) is not None and batch[key] != wanted:
                            raise ValueError(f"Measurement has conflicting {key}")
                    for index, item in enumerate(batch.get("raw", {}).get("items", [])):
                        if not isinstance(item.get("entries"), list):
                            raise ValueError("Dataset-source raw.items entry lacks the full entries list")
                        if not batch.get("measurement_id"):
                            raise ValueError("Missing source measurement_id")
                        event_ids.add((str(batch["measurement_id"]), index))
                        scan_records.append((cfg.time(item.get("time")), batch, index, item))
                scan_records = merge_monitor_records(scan_records)
                scan_records.sort(key=lambda x: (x[0], str(x[1]["measurement_id"]), x[2]))
                for when, batch, index, item in scan_records:
                    original_time = item["time"]
                    robot = item.get("scanner")
                    if not robot:
                        raise ValueError("Missing scan scanner identity")
                    source_key = (session_ref, str(batch["measurement_id"]), index)
                    content = canonical(item)
                    if source_key in seen_scans:
                        if seen_scans[source_key] != content:
                            raise ValueError(f"Conflicting source scan identity: {source_key}")
                        stats["duplicate_source_records_skipped"] += 1
                        continue
                    seen_scans[source_key] = content
                    scan_id = identity("scan_", source_key)
                    offset = (when - start).total_seconds()
                    monitor = item.get("monitor_report") or {}
                    sync = "move2scan" in monitor
                    if sync:
                        cmd, loc = synchronized_visit(monitor, spec, commands, robot, cfg.expected_experiment, offset)
                        target, visit_row, moved_at, scanning = cmd["target"], cmd["row"], cmd["offset"], True
                        context, f, ft, context_error = None, None, None, ""
                    else:
                        target, visit_row, moved_at, scanning = planned_visit(roster, commands, robot, offset)
                        context, f, ft, context_error = robot_context(frames, times, when, robot, cfg)
                        loc = (context or {}).get("location") or {}
                    g = grid_index.get(coord_key(target)) if target else None
                    estimated = (numeric(loc.get("x")), numeric(loc.get("y")))
                    distance = math.dist(estimated, target) if target and None not in estimated and not context_error else None
                    exclusions = []
                    if scan_purpose(monitor) == "warmup":
                        exclusions.append("warmup")
                    if sync and monitor["move2scan"]["outcome"] == "intermediate":
                        exclusions.append("move2scan_intermediate_attempt")
                    if monitor:
                        if monitor.get('status') != 'completed' or monitor.get('restore_ok') is not True:
                            exclusions.append('monitor_' + str(monitor.get('status', 'unknown')))
                        first_epoch = numeric(monitor.get('started_epoch'))
                        last_epoch = numeric(monitor.get('completed_epoch'))
                        if not sync and first_epoch is not None and last_epoch is not None:
                            for command in commands.get(robot, []):
                                move_epoch = start.timestamp() + command['offset']
                                if command['action'] in ('mobility.move', 'mobility.move2scan', 'mobility.in2out', 'mobility.out2in') and first_epoch <= move_epoch <= last_epoch:
                                    exclusions.append('capture_interval_crosses_scheduled_motion')
                                    break
                    if offset < 0:
                        exclusions.append("before_script_start")
                    if not scanning:
                        exclusions.append("outside_scheduled_scan_window")
                    if target is None:
                        exclusions.append("unknown_intended_target")
                    elif not g or g["scan_target"] != "1":
                        exclusions.append("target_outside_survey_grid")
                    if context_error:
                        exclusions.append(context_error)
                    if None in estimated or loc.get("mode") not in ("estimated", "measured"):
                        exclusions.append("no_usable_estimated_location")
                    if not sync and moved_at is not None and offset - moved_at < cfg.settling_seconds:
                        exclusions.append("scheduled_settling")
                    if distance is not None and distance > cfg.max_target_error_m:
                        exclusions.append("estimated_target_error")
                    status_frame = prior_frame(frames, times, when)
                    if status_frame and status_frame["snapshot"].get("nms_status", {}).get("experiment_stop_state", {}).get("stop"):
                        exclusions.append("experiment_stopped")
                    qualified = not exclusions
                    # Full source items and entries are already in the embedded archive.
                    # Keep their locators and the evidence needed to read the map directly.
                    metadata = {"source_archive": source_dir + "/dataset_source.zip", "source_measurement_id": batch["measurement_id"],
                                "source_item_index": index, "source_batch_time": batch.get("time_local"),
                                "source_report_id": monitor.get("report_id"),
                                "trigger": monitor.get("trigger"), "restore_ok": monitor.get("restore_ok"),
                                "monitor_status": monitor.get("status"),
                                "dwell_seconds": ((monitor.get("capture_manifest") or {}).get("config") or {}).get("dwell_seconds"),
                                **({"purpose": monitor["purpose"]} if "purpose" in monitor else {}),
                                "capture_started_epoch": monitor.get("started_epoch"),
                                "capture_completed_epoch": monitor.get("completed_epoch"),
                                "source_session_uid": uid, "source_experiment_id": cfg.expected_experiment,
                                "frame_time_local": f.get("time_local") if f else None,
                                "frame_age_s": (when - ft).total_seconds() if ft else None,
                                "robot_last_seen": (context or {}).get("last_seen"),
                                "location_timestamp": loc.get("updated_at"), "location_age_verified": False,
                                "scan_time_basis": "source item.time; acquisition semantics unverified",
                                "scan_identity_basis": "session + measurement_id + item index; physical retry deduplication not asserted",
                                "phase": g.get("phase") if g else None, "room": g.get("room_id") if g else None,
                                "planned_command_row": visit_row, "planned_last_move_offset_s": moved_at,
                                "strict_trace_qualified": None}
                    if sync:
                        metadata.update(move2scan=monitor["move2scan"],
                                        scan_time_basis="inline AX210 acquisition before AprilTag solve")
                    base = dict.fromkeys(COLUMNS, "")
                    base.update(survey_id=cfg.survey_id, source_session_ref=session_ref,
                                scan_id=scan_id, robot_id=robot, scan_time=when.isoformat(), scan_time_original=original_time,
                                visit_id=f"{session_ref}/{robot}/{visit_row}", grid_id=g["grid_id"] if g else "",
                                intended_x_m=target[0] if target else "", intended_y_m=target[1] if target else "",
                                estimated_x_m=estimated[0], estimated_y_m=estimated[1], estimated_heading_deg=numeric(loc.get("heading_deg")),
                                location_mode=loc.get("mode") or "unknown", distance_to_target_m=distance,
                                interval_kind="scan" if scanning else "unknown", script_offset_s=offset,
                                qualified=int(qualified), exclusion_reason=";".join(exclusions), qualification_method="move2scan_v1" if sync else METHOD,
                                scan_metadata_json=canonical(metadata))
                    for ap_id, band, radio_id, band_label in expected_radios:
                        ap, interface, radio_time = ap_context(frames, times, when, ap_id, band, cfg)
                        bssid = mac((interface or {}).get("bssid"))
                        matches = [(i, entry) for i, entry in enumerate(item["entries"])
                                   if bssid and mac(entry.get("bssid")) == bssid]
                        if len(matches) > 1:
                            raise ValueError(f"Multiple readings for {radio_id} within {scan_id}; sample identity must be resolved, not silently averaged")
                        entry_index, entry = matches[0] if matches else (None, {})
                        entry_source = None
                        if entry_index is not None:
                            locations = item.get("entry_source_locations")
                            measurement_id, item_index, original_index = (
                                locations[entry_index] if locations is not None
                                else (str(batch["measurement_id"]), index, entry_index)
                            )
                            entry_source = {"measurement_id": measurement_id, "item_index": item_index,
                                            "entry_index": original_index}
                        signal = numeric(entry.get("signal"))
                        observed = signal is not None
                        radio = interface or {}
                        snapshot = {"ap_id": ap_id, "radio_id": radio_id, "band": band_label,
                                    "bssid": bssid or None, "ssid": entry.get("ssid", radio.get("ssid")),
                                    "channel_id": radio.get("channel"), "center_frequency_mhz": numeric(entry.get("freq", radio.get("freq_mhz"))),
                                    "channel_width_mhz": numeric(radio.get("channel_width_mhz")),
                                    "tx_power_dbm": numeric(radio.get("tx_power_dbm")),
                                    "tx_power_mode": radio.get("tx_power_mode") or cfg.tx_power_mode,
                                    "tx_power_reference": radio.get("tx_power_reference") or "unspecified"}
                        # A measured frequency disagreement invalidates borrowed channel/width.
                        if entry and numeric(entry.get("freq")) != numeric(radio.get("freq_mhz")):
                            snapshot["channel_id"] = None
                            snapshot["channel_width_mhz"] = None
                        settings_id = identity("settings_", snapshot)
                        if settings_id not in settings:
                            settings[settings_id] = {"radio_settings_id": settings_id, **snapshot, "source": "scan + historical AP status + explicit operator defaults", "timestamp": radio_time.isoformat() if radio_time else None, "valid_from": None, "valid_until": None, "first_observed_at": when.isoformat(), "last_observed_at": when.isoformat()}
                        settings[settings_id]["first_observed_at"] = min(settings[settings_id]["first_observed_at"], when.isoformat())
                        settings[settings_id]["last_observed_at"] = max(settings[settings_id]["last_observed_at"], when.isoformat())
                        row = {**base, **{k: v for k, v in snapshot.items() if k in COLUMNS},
                               "radio_settings_id": settings_id, "rssi_dbm": signal,
                               "observation_status": "observed" if observed else "invalid",
                               "radio_metadata_source": "scan+ap_status" if interface else "unknown",
                               "radio_metadata_time": radio_time.isoformat() if radio_time else "",
                               "observation_metadata_json": canonical({"source_entry_ref": entry_source,
                                   "first_epoch": entry.get("first_epoch"), "last_epoch": entry.get("last_epoch"),
                                   "absence_reason": "" if observed else ("invalid_signal" if entry else "expected_bssid_absent_scan_scope_unknown" if interface else "no_fresh_ap_bssid_mapping"),
                                   "mapping_policy": "exact historical AP.interfaces BSSID; no strongest-signal or BH fallback",
                                   "tx_power_mode_fallback": cfg.tx_power_mode})}
                        for field in ('RSSI_0', 'RSSI_1', 'normalized_RSSI_0', 'normalized_RSSI_1',
                                      'samples_0', 'samples_1', 'paired_samples', 'normalization_status'):
                            row[field] = entry.get(field)
                        writer.writerow(row)
                        stats["observations"] += 1
                        stats["observed" if observed else "invalid"] += 1
                        record_coverage(row, covered, stats)
                    stats["scans"] += 1
                    stats["qualified_scans" if qualified else "excluded_scans"] += 1
                    reasons.update(exclusions)
                    session_scans += 1
                    source_entry_count += len(item["entries"])
                    all_times.append(when)
                source_sessions.append({"source_session_ref": session_ref, "site_id": site["site_id"], "source_site_id": cfg.expected_site,
                                        "experiment_id": cfg.expected_experiment, "session_uid": uid, "original_session_id": session_id,
                                        "source_archives": sources, "selected_version": "Operator-selected DataLake dataset source; manifest and all file hashes verified",
                                        "source_manifest": spec.source_manifest, "final_result": spec.session_meta.get("final_result"),
                                        "session_state": spec.session_meta.get("state"),
                                        "start_at": start.isoformat(), "report_rows": session_scans, "raw_detected_entries": source_entry_count,
                                        "archive_meta": archive.read("archive_meta.json", {}),
                                        "command_csv_binding": "Embedded CommandSheet.csv verified against source_manifest SHA-256"})
        if not all_times:
            raise ValueError("No full raw scan items found in selected dataset-source exports")
        ap_config = {"aps": [], "radio_settings_snapshots": list(settings.values()),
                     "placement_model": "2D with historical status height where recorded",
                     "configuration_consistency": "All fresh known AP positions compared; radio setting variations retained separately",
                     "compatibility_status": "known positions checked; unknown settings remain unknown"}
        for ap_id in cfg.ap_ids:
            p = placements.get(ap_id, (None, None, None))
            ap_config["aps"].append({"ap_id": ap_id, "x_m": p[0], "y_m": p[1], "antenna_height_m": p[2],
                                     "coordinate_frame_id": site["coordinate_frame_id"], "position_source": "operator_estimate",
                                     "position_note": "Historical AP status configuration; not independently measured by this tool",
                                     "source_location": ap_records.get(ap_id, {}).get("location"),
                                     "radios": [{"radio_id": rid, "band": label} for aid, _, rid, label in expected_radios if aid == ap_id]})
            if p[0] is None:
                warnings.append(f"{ap_id}: no fresh historical AP position; left unknown")
        ap_config["ap_config_id"] = identity("apcfg_", ap_config)
        required = [r[2] for r in expected_radios]
        expected = {(g["grid_id"], rid) for g in grid if g["scan_target"] == "1" for rid in required}
        covered.intersection_update(expected)
        targets = {g["grid_id"] for g in grid if g["scan_target"] == "1"}
        missing = sorted(expected - covered)
        validation = {"status": "ok", "counts": dict(stats), "sessions": len(source_sessions), "exclusion_reasons": dict(reasons),
                      **coverage_counts(targets, required, covered), "covered_grid_points_any_radio": len({g for g, _ in covered}),
                      "warnings": warnings}
        with (root / "measurements.csv").open(encoding="utf-8", newline="") as rows:
            report = quality.analyse(csv.DictReader(rows), plans, set(required), targets)
        validation["measurement_quality"] = report["summary"]
        write_json(root / "validation/measurement_quality.json", report)
        (root / "validation/measurement_quality.md").write_text(
            quality.markdown(report, cfg.survey_id, validation), encoding="utf-8")
        write_json(root / "validation/validation_report.json", validation)
        write_json(root / "validation/missing_coverage.json", [{"grid_id": g, "radio_id": r} for g, r in missing])
        (root / "README.md").write_text(
            "# Measured radiomap dataset\n\nDataset-source raw.items supplies measurements; the embedded command CSV is hash-verified.\n"
            "Locations use prior robot status at the scan timestamp, never batch upload time or future frames.\n"
            "Qualification uses scheduled settling, recent status, and target proximity; it does not certify stationary acquisition.\n"
            "Full source entries (including other APs/BH interfaces) are preserved in scan_metadata_json and original dataset-source ZIPs.\n"
            "Coverage requires both normalized antenna values per radio across qualified visits. Only exact historical AP interface BSSIDs map to selected radios. No averaging or missing-RSSI floor is applied.\n"
            "Archive success does not itself certify experiment success or survey completeness.\n"
            "See manifest.json and validation/ for source selection, settings and coverage.\n", encoding="utf-8")
        manifest = {"schema_version": "radiomap-v2", "dataset_kind": "measured", "survey_id": cfg.survey_id,
                    "site_id": site["site_id"], "site_version": site["site_version"],
                    "layout_version": site["layout"]["layout_version"], "restriction_version": site["restrictions"]["restriction_version"],
                    "grid_version": site["grid"]["grid_version"], "ap_config_id": ap_config["ap_config_id"],
                    "survey_title": cfg.survey_title, "survey_status": "complete" if expected and not missing else "partial",
                    "survey_status_policy": validation["coverage_basis"], "collection_started_at": min(all_times).isoformat(), "collection_ended_at": max(all_times).isoformat(),
                    "collection_time_basis": "original item.time; acquisition semantics unverified", "timezone": cfg.timezone_name,
                    "exported_at": datetime.now(cfg.tz()).isoformat(),
                    "source_sessions": source_sessions, "required_radio_ids": required, "ap_config": ap_config,
                    "grid_spacing_m": site["grid"].get("spacing_m"), "grid_origin_m": site["grid"].get("origin_m"), "grid_cell_anchor": site["grid"].get("cell_anchor"),
                    "site_metadata_path": "site/site.json", "measurement_csv_path": "measurements.csv",
                    "assets": {"physical_layout": "site/layout.svg", "semantic_layout": {"status": "not_recorded"}, "restrictions": "site/restrictions.json", "grid": "site/grid.csv"},
                    "producer": {"name": "build_radiomap_dataset", "version": VERSION,
                                 "qualification_policy": {"policy_id": METHOD, "settling_seconds": cfg.settling_seconds,
                                   "max_frame_age_seconds": cfg.max_frame_age_seconds, "max_robot_age_seconds": cfg.max_robot_age_seconds,
                                   "max_ap_age_seconds": cfg.max_ap_age_seconds, "max_target_error_m": cfg.max_target_error_m,
                                   "strict_trace_validation": False, "no_future_status": True}},
                    "measurement_method": {"model": "2D RSSI radio map", "receiver_antenna_height_m": None},
                    "public_provenance": {"site_display_name": site["public_display_name"], "dataset_description": cfg.survey_title,
                                          "collection_method": "Robot Wi-Fi scans merged from explicitly selected sessions", "experiment_labels": [cfg.expected_experiment], "limitations": warnings},
                    "expected_records": {"source_reports": stats["scans"], "observations": stats["observations"], "grid_points": len(grid), "expected_radios": len(required)},
                    "csv": {"encoding": "UTF-8", "delimiter": ",", "quoting": "RFC 4180", "line_ending": "CRLF", "header": COLUMNS, "null_representation": "empty scalar field"},
                    "notes": cfg.layout_assertion, "files": []}
        for p in sorted(root.rglob("*")):
            if p.is_file():
                relative = p.relative_to(root).as_posix()
                manifest["files"].append({"path": relative, "bytes": p.stat().st_size, "sha256": digest(p),
                                          "role": "measurements" if relative == "measurements.csv" else "source_artifact" if relative.startswith("sources/") else "metadata_or_asset"})
        write_json(root / "manifest.json", manifest)
        staged = Path(tmp) / "dataset.zip"
        with zipfile.ZipFile(staged, "w", zipfile.ZIP_DEFLATED) as z:
            for p in sorted(root.rglob("*")):
                if p.is_file():
                    z.write(p, p.relative_to(root).as_posix())
        # Exclusive destination creation also protects against concurrent exporters.
        with output.open("xb") as dest, staged.open("rb") as src:
            shutil.copyfileobj(src, dest)
    print(f"Wrote {output}\n{stats['scans']} scans; {stats['observations']} rows; {stats['qualified_scans']} schedule-screened scans; {len(covered)}/{len(expected)} grid/radio pairs.")
    return validation

