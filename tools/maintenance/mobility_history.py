"""Local maintenance history. The preparation gate serializes writers in one NMS."""
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

HISTORY = Path(__file__).with_name("robot_maintenance.json")


def record_failure(snapshot, scanner, stop, fallback):
    if stop.get("kind") != "failure":
        return
    import config

    uid = snapshot["registration_uid"]
    data = json.loads(HISTORY.read_text(encoding="utf-8-sig"))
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
    tmp = None
    try:
        with NamedTemporaryFile(mode="w", dir=HISTORY.parent, encoding="utf-8",
                                prefix=HISTORY.name, delete=False) as stream:
            tmp = Path(stream.name)
            json.dump(data, stream, ensure_ascii=False, indent=2, allow_nan=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, HISTORY)
    finally:
        if tmp:
            tmp.unlink(missing_ok=True)
