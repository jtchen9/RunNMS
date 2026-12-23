"""Failure-time route truncation. No changes to admission or the original CSV."""
import json
import logging
import math
from copy import deepcopy
from collections import defaultdict
from tools.preparation.nms_preparation_batch import segment_distance

from tools.preparation.nms_preparation_gate import ACTIVITY, active, prefix

log = logging.getLogger(__name__)


def point(p):
    if p.get("location_ok", True) is not True:
        raise ValueError("Invalid mobility pose")
    xy = float(p["x_m"]), float(p["y_m"])
    if not all(map(math.isfinite, xy)):
        raise ValueError("Nonfinite mobility pose")
    return xy


def destination(start, fields, macros):
    from checker.static_safety_core import macro_planned_pose_from_current
    action = fields["action"]
    args = json.loads(fields["args_json"])
    if action in macros:
        return point(macro_planned_pose_from_current(dict(x_m=start[0], y_m=start[1]), macros[action]))
    if action == "mobility.report.location":
        return start
    if action not in ("mobility.move", "mobility.move2scan"):
        raise ValueError("Unknown movement " + action)
    if "x_m" in args and "y_m" in args:
        return point(args)
    if "target_x_m" in args and "target_y_m" in args:
        return point(dict(x_m=args["target_x_m"], y_m=args["target_y_m"]))
    if "dx_m" in args or "dy_m" in args:
        return point(dict(x_m=start[0]+float(args.get("dx_m", 0)),
                          y_m=start[1]+float(args.get("dy_m", 0))))
    raise ValueError("Missing movement target")


def near(record, xy, a, b, radius):
    # Never depend on the failed robot's destination fix. A deliberate
    # cutoff, in contrast, occupies just the last safe parking point.
    c, d = record.get("failed_segment") or (xy, xy)
    return segment_distance(a, b, c, d) <= radius + 1e-9


def path_conflict(scanner, start, end):
    import config
    for owner, record in records(active()).items():
        if owner != scanner and record.get("stopped_at") and (record.get("xy") or record.get("failed_segment")):
            if near(record, record.get("xy"), start, end, float(config.MOBILITY_ROBOT_RESTRICT_RADIUS_M)):
                return owner
    return ""


def truncate(routes, anchors, stops, radius, now, macros):
    """Mutate copies only. Each iteration removes at least one waiting row.

    anchors map each robot to (measured position, outstanding target or None).
    Use issue time as the earliest possible arrival at a future stationary point.
    Previously removed tails are never reconstructed or restored.
    """
    if not math.isfinite(radius) or radius <= 0:
        raise ValueError("Invalid clearance")
    legs = {}
    for robot, (current, outstanding) in anchors.items():
        pos = outstanding or current
        legs[robot] = []
        for xid, fields in routes.get(robot, []):
            end = destination(pos, fields, macros)
            legs[robot].append((fields["execute_at"], xid, pos, end))
            pos = end
    deleted = []
    while True:
        obstacles = {}
        for name, record in stops.items():
            if record.get("stopped_at"):
                obstacles[name] = (now, record.get("xy"))
            elif legs[name]:
                obstacles[name] = (legs[name][-1][0], legs[name][-1][3])
            else:
                current, outstanding = anchors[name]
                obstacles[name] = (now, outstanding or current)
        first = None
        for robot, path in legs.items():
            current, outstanding = anchors[robot]
            for owner, (since, xy) in obstacles.items():
                if robot == owner:
                    continue
                if since <= now and near(stops[owner], xy, current, outstanding or current, radius):
                    raise ValueError(f"{robot} already inside or moving into {owner}'s clearance")
                for i, (at, xid, start, end) in enumerate(path):
                    if max(at, now) >= since and near(stops[owner], xy, start, end, radius):
                        candidate = (at, robot, i, owner)
                        if first is None or candidate < first:
                            first = candidate
                        break
        if first is None:
            for name, (since, xy) in obstacles.items():
                if not stops[name].get("stopped_at"):
                    stops[name].update(xy=xy, reserved_from=since,
                                       last_safe_id=legs[name][-1][1] if legs[name] else None)
            return deleted
        at, robot, i, owner = first
        tail = legs[robot][i:]
        deleted.extend(row[1] for row in tail)
        del legs[robot][i:]
        prev = stops.get(robot, {})
        stops[robot] = dict(kind="route_cut", cause=owner, cutoff=at,
                            removed=prev.get("removed", 0)+len(tail))


def records(doc):
    return (doc or {}).get("runtime", {}).get("route_stops", {})


def retired(doc, scanner):
    return bool(records(doc).get(scanner, {}).get("stopped_at"))


def _parking_point(scanner):
    from m8mobility_state_store import _load_true
    return point(_load_true(scanner))


def _derive(doc, rows, names, now, failed, reason):
    import config, utility
    from m8mobility_state_store import key_state, key_time, _load_true, _load_planned, _load_stop
    stops = doc["runtime"].setdefault("route_stops", {})
    routes = defaultdict(list)
    for xid, fields in rows:
        if fields.get("registration_uid") == doc["snapshot"]["registration_uid"]:
            routes[fields["scanner"]].append((xid, fields))
    for path in routes.values():
        path.sort(key=lambda row: row[1]["execute_at"])
    deleted, retiring = [], []
    if failed:
        tail = routes.pop(failed, [])
        deleted.extend(xid for xid, _ in tail)
        stops[failed] = dict(kind="failure", reason=reason, stopped_at=now,
                             removed=stops.get(failed, {}).get("removed", 0)+len(tail))
        retiring.append(failed)
    states = {n:config.r.hget(key_state(n), "state") for n in names}
    for n, record in stops.items():
        if not record.get("stopped_at") and not routes.get(n) and states[n] == "s0idle":
            record.update(stopped_at=now)
            retiring.append(n)
    if not retiring:
        return None
    try:
        if failed:
            start = utility._hget_json(key_state(failed), "last_s0_start_json")
            target = utility._hget_json(key_state(failed), "last_s0_target_json")
            if not target:
                raise ValueError("Missing original movement segment for " + failed)
            stops[failed]["failed_segment"] = [point(start), point(target)]
            if config.r.hget(key_time(failed), "matched_terminal_report") != "1":
                raise ValueError("Movement completion unconfirmed for " + failed)
        latch = _load_stop()
        if latch.get("stop"):
            raise ValueError(latch.get("reason") or "Existing global stop")
        for n in retiring:
            if n != failed:
                stops[n]["xy"] = _parking_point(n)
        anchors = {}
        for n in names:
            if retired(doc, n):
                continue
            if states[n] not in ("s0idle", "s1waiting_report"):
                raise ValueError(f"Unresolved motion for {n}")
            anchors[n] = (point(_load_true(n)), None if states[n] == "s0idle" else point(_load_planned(n)))
        radius = float(config.MOBILITY_ROBOT_RESTRICT_RADIUS_M)
        macros = config.mobility_bump_crossing_macros()
        # Recheck measured endpoints each time a retained prefix finishes.
        # Do not publish tentative cuts if an in-flight conflict aborts planning.
        proposed = deepcopy(stops)
        removed = truncate(routes, anchors, proposed, radius, now, macros)
        stops.update(proposed)
        deleted.extend(removed)
        for n, record in stops.items():
            if not record.get("stopped_at") and not record["last_safe_id"] and states[n] == "s0idle":
                record.update(stopped_at=now, xy=_parking_point(n))
                retiring.append(n)
        return deleted, retiring, ""
    except Exception as exc:
        # Keep the failed robot's retirement, but do not authorize continued motion.
        return deleted, retiring, str(exc) or type(exc).__name__


def _commit(uid, failed=None, reason=""):
    import config, utility
    from redis.exceptions import WatchError
    from m8mobility_state_store import key_state, KEY_STOP
    from tools.preparation.nms_preparation_lifecycle import Lifecycle
    store = Lifecycle(config.r, prefix())
    stream = config.KEY_MOBILITY_CMD_STREAM
    registry = config.KEY_EXPERIMENT_REGISTRY
    for _ in range(8):
        with config.r.pipeline() as pipe:
            pipe.watch(store.active_key, store.key(uid), stream, registry, KEY_STOP)
            if pipe.get(store.active_key) != uid:
                return False
            doc = json.loads(pipe.get(store.key(uid)))
            rt, snap = doc["runtime"], doc["snapshot"]
            registry_rows = pipe.xrange(registry, count=2)
            if (len(registry_rows) != 1 or registry_rows[0][1].get("registration_uid") != uid
                    or registry_rows[0][1].get("state") != "registered" or not rt["released"]
                    or rt["cancel_requested"] or doc.get("remote_inactive") or doc.get("locally_closed")):
                return False
            names = json.loads(registry_rows[0][1]["mobility_scanners_json"])
            if failed and failed not in names:
                return False
            if failed and retired(doc, failed):
                return True
            now = utility.local_ts()
            if now < snap["start_at"]:
                return False
            rows = pipe.xrange(stream)
            result = _derive(doc, rows, names, now, failed, reason)
            if result is None:
                return True
            deleted, retiring, fallback = result
            commands = {}
            for name in retiring:
                key = config.key_cmd_stream(name)
                pipe.watch(key)
                commands[name] = [xid for xid, f in pipe.xrange(key)
                                  if f.get("registration_uid") == uid or f.get("mobility_s1_managed") == "1"]
            identity = {k:snap[k] for k in ("lab_id","experiment_id","session_id","registration_uid")}
            if fallback:
                rt["route_stop_fallback"] = fallback
            store.expiry(pipe, doc)
            pipe.multi()
            if deleted:
                pipe.xdel(stream, *deleted)
            for n, ids in commands.items():
                key = config.key_cmd_stream(n)
                if ids:
                    pipe.xdel(key, *ids)
                entry = rt["route_stops"][n]
                label = "Mobility failure: " + reason if n == failed else "Route truncated for " + entry["cause"]
                pipe.hset(key_state(n), mapping=dict(state="s7stopped", state_detail=label[:300],
                          state_updated_at=now, stop_reason=label[:300], stop_experiment="true",
                          robot_safety_state="UNSAFE_STOP" if n == failed else "ROUTE_TRUNCATED"))
                for action in ("scan.stop", "sta.shutdown"):
                    pipe.xadd(key, dict(identity, action=action, category=action.split(".")[0],
                              args_json=json.dumps({"_experiment":identity}), execute_at=now,
                              created_at=now, route_end="1"))
            if fallback:
                pipe.set(KEY_STOP, json.dumps(dict(stop=True, reason=fallback, updated_at=now)))
            store.write_record(pipe, uid, doc)
            try:
                pipe.execute()
            except WatchError:
                continue
            from tools.battery.nms_battery_api import record_end
            if fallback or commands:
                record_end(uid, now, "global_stop" if fallback else "robot_stop",
                           None if fallback else list(commands))
            if failed:
                # Only after the Redis transaction succeeds. Never block retirement on logging errors.
                try:
                    from tools.maintenance.mobility_history import record_failure
                    record_failure(snap, failed, rt["route_stops"][failed], fallback)
                except Exception:
                    log.exception("Maintenance history not saved for %s / %s", uid, failed)
            log.warning("Mobility stops for %s: %s; global fallback=%s", uid, rt["route_stops"], fallback)
            return True
    raise RuntimeError("Concurrent route changes prevented a safe commit")


def failure(scanner, detail):
    """Return True only when the active experiment owns the stop decision."""
    with ACTIVITY:
        try:
            doc = active()
            if doc and doc["runtime"].get("released"):
                return _commit(doc["snapshot"]["registration_uid"], scanner, detail)
        except Exception:
            log.exception("Failed to process route truncation for %s", scanner)
        return False


def settle():
    """Finish a planned cut only after all retained movements have actually settled."""
    import config
    from m8mobility_state_store import key_state, _save_stop
    with ACTIVITY:
        doc = active()
        for name, record in records(doc).items():
            if record.get("stopped_at"):
                continue
            last = record.get("last_safe_id")
            if last and config.r.xrange(config.KEY_MOBILITY_CMD_STREAM, min=last, max=last, count=1):
                continue
            if config.r.hget(key_state(name), "state") == "s0idle":
                try:
                    _commit(doc["snapshot"]["registration_uid"])
                except Exception:
                    _save_stop(True, "Route truncation reconciliation failed")
                    raise
                break
