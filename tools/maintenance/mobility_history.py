"""Local maintenance history. The preparation gate serializes writers in one NMS."""
from threading import RLock
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

HISTORY = Path(__file__).with_name("robot_maintenance.json")


# All maintenance file writers share the single NMS process.
history_lock = RLock()


def read_history():
    try:
        raw = HISTORY.read_text(encoding="utf-8-sig")
    except FileNotFoundError:
        return {"failures": [], "reviews": [], "workload_runs": {}, "component_totals": {}}
    return json.loads(raw)


def record_end(uid, stamp, reason, robots=None):
    if not uid:
        return
    with history_lock:
        data = read_history()
        run = data.setdefault("workload_runs", {}).setdefault(uid, {})
        stops = run.setdefault("stops", {})
        for name in (["*"] if robots is None else robots):
            stops.setdefault(name, dict(at=stamp, reason=reason))
        # Preserve the end snapshot even if a final cumulative report arrives later.
        for name, row in run.get("robots", {}).items():
            if robots is None or name in robots:
                row.setdefault("at_stop", row["accumulated"])
        save_history(data)


def record_failure(snapshot, scanner, stop, fallback):
    with history_lock:
        _record_failure(snapshot, scanner, stop, fallback)


def _record_failure(snapshot, scanner, stop, fallback):
    if stop.get("kind") != "failure":
        return
    import config

    uid = snapshot["registration_uid"]
    data = read_history()
    events = data["failures"]
    if any(e["registration_uid"] == uid and e["robot"] == scanner for e in events):
        return
    event = dict(registration_uid=uid, experiment_id=snapshot["experiment_id"],
                 stopped_at=stop["stopped_at"], robot=scanner, reason=stop["reason"],
                 failed_segment=stop.get("failed_segment"), global_stop_reason=fallback or None,
                 workload_at_stop={}, diagnosis=None, mechanical_failure=None, action=None)
    for part in ("motor", "wheel"):
        key = f"{config.KEY_PREFIX}maintenance:{scanner}:{part}"
        try:
            event["workload_at_stop"][part] = config.r.hgetall(key) or None
        except Exception:
            event["workload_at_stop"][part] = None
    events.append(event)
    save_history(data)


def save_history(data):
    tmp = None
    try:
        with NamedTemporaryFile(mode="w", dir=HISTORY.parent, encoding="utf-8",
                                prefix=HISTORY.name + ".", suffix=".tmp", delete=False) as stream:
            tmp = Path(stream.name)
            json.dump(data, stream, ensure_ascii=False, indent=2, allow_nan=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, HISTORY)
    finally:
        if tmp:
            tmp.unlink(missing_ok=True)
