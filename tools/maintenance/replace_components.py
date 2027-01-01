"""Offline site-local motor/wheel replacement. Stop RunNMS, leave Redis running."""
import argparse
from copy import deepcopy
from datetime import date, datetime
import json
from pathlib import Path
from tempfile import mkdtemp

import config
import utility
from tools import mechanical_workload as workload
from tools.maintenance import mobility_history as history


def _backup(scanner, cached):
    root = Path.home() / "RunNMS-backups"
    root.mkdir(exist_ok=True)
    folder = Path(mkdtemp(prefix=f"{scanner}-{datetime.now():%Y%m%d-%H%M%S}-", dir=root))
    if history.HISTORY.exists():
        (folder / history.HISTORY.name).write_bytes(history.HISTORY.read_bytes())
    (folder / "redis.json").write_text(json.dumps(cached, indent=2), encoding="utf-8")
    return str(folder)


def _snapshot(values):
    if not values:
        return None
    result = dict(values)
    for key in workload.FIELDS:
        cast = int if key.endswith("_count") else float
        result[key] = cast(values[key])
        if not 0 <= result[key] <= 1e10:
            raise ValueError("Invalid historical total: " + key)
    return result


def replace(robot, selection, day, reason):
    from tools.preparation.nms_preparation_gate import active
    scanner = "twin-scout-" + robot.lower().removeprefix("twin-scout-")
    site = config.NMS_LAN_SITE
    if scanner not in config.SITE_RESIDENTS[site]["robots"]:
        raise ValueError(f"{scanner} does not belong to {site}")
    if selection not in ("motor", "wheel", "both"):
        raise ValueError("Choose motor, wheel or both")
    parts = ["motor", "wheel"] if selection == "both" else [selection]
    day = date.fromisoformat(day).isoformat()
    if day > date.today().isoformat() or not reason.strip():
        raise ValueError("Supply an actual replacement date and reason")
    keys = {part: workload.component_key(scanner, part) for part in parts}
    with history.history_lock, config.r.pipeline() as pipe:
        pipe.watch(*keys.values(), config.KEY_EXPERIMENT_REGISTRY)
        if active() or pipe.xlen(config.KEY_EXPERIMENT_REGISTRY):
            raise RuntimeError("Finish and clear the registered experiment first")
        data = history.read_history()
        latest = data.setdefault("component_totals", {}).setdefault(scanner, {})
        events = data.setdefault("component_replacements", [])
        cached = {part: pipe.hgetall(key) for part, key in keys.items()}
        previous = [ev for ev in events if ev["robot"] == scanner
                    and set(parts).intersection(ev["parts"])]
        duplicate = next((ev for ev in previous if ev["date"] == day), None)
        if duplicate and (duplicate["parts"] != parts or duplicate["reason"] != reason):
            raise ValueError("Conflicting replacement on this date. Review component_replacements.")
        if any(ev["date"] > day for ev in previous):
            raise ValueError("A later replacement is already recorded")
        if not duplicate:
            stamp = utility.local_ts()
            retired = {}
            for part in parts:
                old = _snapshot(latest.get(part)) or _snapshot(cached[part])
                if old and old.get("last_updated_at", "")[:10] > day:
                    raise ValueError("Workload recorded after replacement date. Reconcile before reset.")
                retired[part] = old
                latest[part] = dict.fromkeys(workload.FIELDS, 0)
                latest[part].update(started_at=stamp, last_updated_at=stamp)
            # Only live cursors can still deliver old increments. Never delete
            # them, change their sequence or credit those increments twice.
            prefix = workload.cursor(scanner, "")
            cursors = sorted(k[len(prefix):] for k in config.r.scan_iter(match=prefix + "*"))
            backup = _backup(scanner, cached)
            event = dict(site=site, robot=scanner, date=day, recorded_at=stamp,
                         parts=parts, reason=reason, retired=deepcopy(retired),
                         prior_cursors=cursors, backup=backup)
            events.append(event)
            history.save_history(data)
        else:
            event = duplicate
        # JSON commits first. A repeat repairs Redis from CURRENT totals,
        # even if new workload has accumulated since the initial replacement.
        pipe.multi()
        for part, key in keys.items():
            pipe.delete(key)
            pipe.hset(key, mapping=latest[part])
            pipe.expire(key, workload.TTL)
        pipe.execute()
        saved = history.read_history()["component_totals"][scanner]
        for part, key in keys.items():
            if saved[part] != latest[part] or _snapshot(config.r.hgetall(key)) != saved[part]:
                raise RuntimeError("Verification failed. Keep NMS stopped and rerun the same command.")
        return dict(status="already_recorded" if duplicate else "recorded",
                    robot=scanner, date=day, backup=event["backup"],
                    verified_moves={p: saved[p]["move_count"] for p in parts},
                    unknown_previous_totals=[p for p in parts if event["retired"][p] is None])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("robot")
    parser.add_argument("selection", choices=("motor", "wheel", "both"))
    parser.add_argument("day", metavar="YYYY-MM-DD")
    parser.add_argument("reason")
    args = parser.parse_args()
    print(json.dumps(replace(**vars(args)), indent=2))
