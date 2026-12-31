"""Join one inline AX210 report to one measured pose. No robot release handshake."""
import json
import logging
import math
import uuid
import time

import config
import utility

log = logging.getLogger(__name__)
TTL = 600
ACTION = "mobility.move2scan"


def key(scanner):
    return f"{config.KEY_PREFIX}move2scan:{scanner}"


def current(scanner):
    return json.loads(config.r.get(key(scanner)) or "{}")


def begin(scanner, args, target):
    from tools.mechanical_workload import scope
    owner = scope(scanner, args)
    if not owner:
        raise ValueError("move2scan requires an active registered experiment")
    ctx = dict(**owner, scanner=scanner, command_id=uuid.uuid4().hex,
               row=int(args["_experiment"]["row_number"]),
               target=[target["x_m"], target["y_m"]], attempt=-1)
    config.r.set(key(scanner), json.dumps(ctx), ex=TTL)


def clear(scanner):
    config.r.delete(key(scanner))


def _c5_mode(pose):
    """Only waive a small net turn at a measured, robust DemoRoom heading."""
    if (not pose.get("location_ok") or (pose.get("confidence") or {}).get("level") != "HIGH"
            or not str(pose.get("source", "")).startswith("apriltag")):
        return "combine"
    try:
        from pathlib import Path
        from tools import build_preferred_direction_lut as lut
        path = Path(__file__).resolve().parents[1] / "sitemap/DemoRoom/tag_location.txt"
        tags = lut.parse_tag_location(path)
        cameras = [lut.CameraCfg("front", 0, .055, 30, 1),
                   lut.CameraCfg("rear", 180, -.075, 15, .6)]
        x, y, h = (float(pose[k]) for k in ("x_m", "y_m", "heading_deg"))
        if all(math.isfinite(v) for v in (x, y, h)) and all(
            lut.eval_pose_heading(x, y, (h + delta) % 360, tags, cameras)["status"] == "GOOD"
            for delta in (0, -5, 5)
        ):
            return "hold"
    except Exception:
        log.exception("C5 geometry unavailable, retaining target heading")
    return "combine"


def issue(pipe, scanner, action, source, *, c5_pose=None):
    ctx = current(scanner)
    if not ctx:
        return {}
    # A stationary camera retry keeps the previous acquisition. A visibility
    # turn changes the pose, invalidating any outstanding unlocated report.
    capture = source == "mobility" or action != "mobility.report.location"
    if capture:
        ctx.pop("sample", None)
        ctx["attempt"] += 1
    ctx.update(token=uuid.uuid4().hex, capture=capture, action=action)
    pipe.set(key(scanner), json.dumps(ctx), ex=TTL)
    fields = {"m2s_token": ctx["token"], "m2s_capture": "1" if capture else "0"}
    if (c5_pose and source == "mobility" and ctx["attempt"] == 0
            and action == "mobility.turn_move_turn.forward" and config.NMS_LAN_SITE == "DemoRoom"):
        fields["m2s_c5"] = _c5_mode(c5_pose)
    return fields


def receive(scanner, report, *, received_epoch=None):
    """Remove large data before normal mobility persistence. Ignore stale polls."""
    sample = report.pop("move2scan", None)
    args = report.get("last_command_args") or {}
    token = args.get("_m2s_token") if isinstance(args, dict) else None
    ctx = current(scanner)
    if not ctx and not token:
        return True
    if not token or token != ctx.get("token") or ctx["action"] != report.get("last_command"):
        log.warning("Ignoring unmatched move2scan report from %s", scanner)
        return False
    if ctx["capture"]:
        sample = sample if isinstance(sample, dict) else {}
        timing = {"nms_received_epoch": time.time() if received_epoch is None else received_epoch}
        sent = sample.get("send_attempt_epoch")
        if type(sent) in (int, float) and 0 < sent < math.inf:
            timing["send_attempt_epoch"] = sent
        sample["transport_timing"] = timing
        # Keep failure evidence in the mobility trace, never as an RSSI zero.
        scan = sample.get("report")
        evidence = {"transport_timing": timing, "status": sample.get("status", "missing"),
                    "attempt": ctx["attempt"], "command_id": ctx["command_id"]}
        evidence.update({k: sample[k] for k in ("motion_finished_epoch", "camera_requested_epoch")
                         if k in sample})
        if isinstance(scan, dict):
            evidence.update({k: scan[k] for k in ("report_id", "status", "restore_ok", "started_epoch",
                             "completed_epoch", "generated_epoch") if k in scan})
        report["move2scan_evidence"] = evidence
        try:
            if not isinstance(scan, dict):
                raise ValueError("no inline scan report")
            if not (scan["status"] == "completed" and scan["restore_ok"] is True
                    and scan["measurements"]["entries"]
                    and report["last_command_received_ts"] <= sample["motion_finished_epoch"]
                    <= scan["started_epoch"] <= scan["completed_epoch"]
                    <= sample["camera_requested_epoch"] <= report["last_command_finished_ts"]):
                raise ValueError("unsuccessful acquisition or inconsistent timing")
            ctx["sample"] = sample
            # Do not overwrite a newer attempt if the S1 timeout just fired.
            stored = config.r.eval("""
                local old = redis.call('GET', KEYS[1])
                if not old then return 0 end
                local active = cjson.decode(old)
                if active.token ~= ARGV[1] then return 0 end
                if not active.sample then
                    redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
                end
                return 1
            """, 1, key(scanner), token, json.dumps(ctx, allow_nan=False), TTL)
            if stored == 0:
                return False
        except Exception as exc:
            evidence["reason"] = str(sample.get("detail") or str(exc))[:200]
            log.warning("move2scan %s missed (%s): %s", scanner, evidence["status"], evidence["reason"])
    return True


def resolve(scanner, loc, result):
    """Only called on the actual S3 AprilTag success path, before S6 can issue again."""
    try:
        ctx = current(scanner)
        sample = ctx.pop("sample", None)
        if not sample or result["transition_to"] not in ("s0idle", "s6issuing_correction"):
            return
        from tools.mechanical_workload import scope
        if not scope(scanner, {"_experiment": ctx}):
            return
        from m3Ingest import accept
        pose = {k: float(loc[k]) for k in ("x_m", "y_m", "heading_deg")}
        if not loc.get("location_ok") or not all(map(math.isfinite, pose.values())):
            return
        scan = sample.pop("report")
        info = {k: ctx[k] for k in ("registration_uid", "experiment_id", "scanner",
                                    "command_id", "row", "target", "attempt")}
        info.update(pose=pose, outcome="intermediate" if result["transition_to"] != "s0idle" else "final",
                    motion_finished_epoch=sample["motion_finished_epoch"],
                    camera_requested_epoch=sample["camera_requested_epoch"],
                    accepted_at=utility.local_ts())
        scan["move2scan"] = info
        timing = dict(sample.get("transport_timing") or {})
        timing["nms_pose_joined_epoch"] = time.time()
        scan["trigger"] = "move2scan"
        accept(scan, scanner, config, info["accepted_at"], timing=timing)
        log.info("move2scan %s %s %s", scanner, scan["report_id"], info["outcome"])
    except Exception:
        # A measurement error must never change the motion state transition.
        log.exception("Could not save move2scan measurement for %s", scanner)
