"""Experiment-only mechanical counters. The per-run cursor survives component resets."""
import json
import logging
import math
import re

from redis.exceptions import WatchError

import config
import utility

TTL = 48 * 60 * 60
FIELDS = ("forward_m", "backward_m", "cw_deg", "ccw_deg", "turn_motor_sec",
          "move_motor_sec", "turn_count", "move_count", "bump_in2out_count",
          "bump_out2in_count", "correction_count", "turn_failure_count",
          "move_failure_count", "collision_count")
log = logging.getLogger(__name__)


def component_key(scanner, part):
    return f"{config.KEY_PREFIX}maintenance:{scanner}:{part}"


def cursor(scanner, uid):
    return f"{config.KEY_PREFIX}workload:{scanner}:{uid}"


def scope(scanner, args):
    from tools.preparation.nms_preparation_gate import active
    identity = args.get("_experiment") or {}
    uid = identity.get("registration_uid")
    if not uid:
        return {}
    doc = active()
    if not doc or not doc["runtime"]["released"] or doc["runtime"]["cancel_requested"]:
        return {}
    snap = doc["snapshot"]
    if uid != snap["registration_uid"] or snap["experiment_id"] != identity.get("experiment_id"):
        return {}
    return dict(registration_uid=uid, experiment_id=snap["experiment_id"])


def tag(pipe, scanner, state_key, correction):
    """Create the cursor in the same transaction as the first motor command."""
    identity = utility._hget_json(state_key, "workload_scope_json")
    if not identity:
        return {}
    key = cursor(scanner, identity["registration_uid"])
    pipe.hsetnx(key, "experiment_id", identity["experiment_id"])
    pipe.expire(key, TTL)
    return dict(identity, workload_correction="1" if correction else "0")


def _apply(scanner, item):
    from tools.maintenance import mobility_history as history
    with history.history_lock:
        return _save_report(scanner, item, history)


def _save_report(scanner, item, history):
    uid, seq, totals = item["registration_uid"], item["sequence"], item["totals"]
    if not re.fullmatch("[0-9a-f]{32}", uid) or type(seq) is not int or seq <= 0:
        raise ValueError("Invalid registration or sequence")
    if set(totals) != set(FIELDS):
        raise ValueError("Unexpected counter fields")
    for field, value in totals.items():
        if type(value) not in (int, float) or not math.isfinite(value) or not 0 <= value <= 1e10:
            raise ValueError("Invalid counter")
        if field.endswith("_count") and type(value) is not int:
            raise ValueError("Non-integer count")
    key = cursor(scanner, uid)
    components = [component_key(scanner, part) for part in ("motor", "wheel")]
    for _ in range(8):
        with config.r.pipeline() as p:
            p.watch(key, *components)
            old = p.hgetall(key)
            if not old or old["experiment_id"] != item["experiment_id"]:
                return None  # Never recreate an expired cursor from a late report.
            if seq <= int(old.get("sequence", 0)):
                return [uid, seq]
            data = history.read_history()
            run = data.setdefault("workload_runs", {}).setdefault(uid, {})
            run["experiment_id"] = old["experiment_id"]
            row = run.setdefault("robots", {}).setdefault(scanner, {})
            latest = data.setdefault("component_totals", {}).setdefault(scanner, {})
            # The file can be ahead of Redis after a crash or WATCH retry.
            saved_seq = row.get("sequence", 0)
            if seq > saved_seq:
                previous = row.get("totals", json.loads(old.get("totals", "{}")))
                delta = {f: round(totals[f] - previous.get(f, 0), 6) for f in FIELDS}
                if min(delta.values()) < 0:
                    raise ValueError("Non-monotone workload")
                now = utility.local_ts()
                accumulated = {}
                for part, component in zip(("motor", "wheel"), components):
                    # The first replacement after this registration owns any
                    # delayed increment. Keep the original snapshot immutable.
                    retired = next((event for event in data.get("component_replacements", [])
                                    if event["robot"] == scanner and part in event["parts"]
                                    and uid in event["prior_cursors"]), None)
                    if retired is not None:
                        late = retired.setdefault("late_totals", {}).setdefault(part, {})
                        base = retired["retired"][part] or {}
                        record = dict(base, last_updated_at=now)
                        for f, change in delta.items():
                            late[f] = round(late.get(f, 0) + change, 6)
                            record[f] = round(base.get(f, 0) + late[f], 6)
                        accumulated[part] = record
                        continue
                    # Import existing counters on first use, then rely on the file.
                    values = latest.get(part) or p.hgetall(component)
                    record = dict(started_at=values.get("started_at", now), last_updated_at=now)
                    for f, change in delta.items():
                        if f.endswith("_count"):
                            record[f] = int(values.get(f, 0)) + change
                        else:
                            record[f] = round(float(values.get(f, 0)) + change, 6)
                    latest[part] = record
                    accumulated[part] = record
                row.update(sequence=seq, totals=totals, last_updated_at=now, accumulated=accumulated)
                history.save_history(data)
            p.multi()
            for part, component in zip(("motor", "wheel"), components):
                p.hset(component, mapping=latest[part])
                p.expire(component, TTL)
            p.hset(key, mapping=dict(sequence=row["sequence"], totals=json.dumps(row["totals"]),
                                     last_updated_at=row["last_updated_at"]))
            p.expire(key, TTL)
            try:
                p.execute()
                return [uid, seq]
            except WatchError:
                continue
    raise RuntimeError("Concurrent maintenance updates")


def ingest(scanner, status):
    acks = []
    reports = (status or {}).get("mechanical_workload")
    if isinstance(reports, list):
        for item in reports[:16]:
            try:
                ack = _apply(scanner, item)
                if ack:
                    acks.append(ack)
            except Exception:
                log.exception("Workload update deferred for %s", scanner)
    return acks
