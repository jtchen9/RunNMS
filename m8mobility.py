"""
Mobility subsystem façade.

Blocks:
- B1) initialization block
- B2) input hook block
- B3) output hook block
- B4) state control block
- B5) API endpoint block for visibility

Phase 1 rule:
- Structural cleanup only; no logic smoothing.
"""
from typing import Dict, Any
from fastapi import APIRouter
import json
import asyncio

from tools.preparation.nms_preparation_gate import (serialized as preparation_serialized,
    guarded_mobility as preparation_guarded, held as preparation_held,
    require_manual_admission as preparation_require_manual, queued_row_current)
import config
import utility
import m8mobility_link as link

from m8mobility_state_store import (
    _clear_outgoing_command_preview, _clear_pending_sequence,  _clear_pose, _load_stop, _save_stop,
    _reset_correction_counter, _set_state, key_state, key_time, key_report, key_pose
)
from m8mobility_state import (
    S0_IDLE, enter_s0idle_on_command, process_s1_event, _get_state, _cancel_runtime_timers,
)
from m8mobility_map import _ensure_mobility_assets_ready

router = APIRouter()


def _delete_stream_rows_for_scanner(stream_key: str, scanner: str) -> int:
    """Delete only rows owned by one scanner from a shared Redis stream."""
    delete_ids = []
    try:
        rows = config.r.xrange(stream_key, min="-", max="+")
    except Exception:
        return 0

    for xid, fields in rows:
        if str((fields or {}).get("scanner") or "").strip() == scanner:
            delete_ids.append(xid)

    if not delete_ids:
        return 0

    try:
        return int(config.r.xdel(stream_key, *delete_ids))
    except Exception:
        return 0


def _clear_command_queues_for_scanner(scanner: str) -> Dict[str, Any]:
    """Clear one scanner's robot queue and rows in shared mobility/traffic queues."""
    robot_key = config.key_cmd_stream(scanner)
    deleted_robot_queue = int(config.r.delete(robot_key))
    deleted_mobility_rows = _delete_stream_rows_for_scanner(
        config.KEY_MOBILITY_CMD_STREAM, scanner
    )
    deleted_traffic_rows = _delete_stream_rows_for_scanner(
        config.KEY_TRAFFIC_CMD_STREAM, scanner
    )

    return {
        "scanner": scanner,
        "deleted_robot_queue_keys": deleted_robot_queue,
        "deleted_mobility_rows": deleted_mobility_rows,
        "deleted_traffic_rows": deleted_traffic_rows,
    }


def _clear_all_command_queues() -> Dict[str, Any]:
    """Clear all current robot command queues plus shared mobility/traffic queues."""
    robot_keys = list(config.r.scan_iter(match=f"{config.KEY_PREFIX}cmd:*"))
    deleted_robot_queue_keys = int(config.r.delete(*robot_keys)) if robot_keys else 0
    deleted_mobility_queue_keys = int(config.r.delete(config.KEY_MOBILITY_CMD_STREAM))
    deleted_traffic_queue_keys = int(config.r.delete(config.KEY_TRAFFIC_CMD_STREAM))

    return {
        "deleted_robot_queue_keys": deleted_robot_queue_keys,
        "deleted_mobility_queue_keys": deleted_mobility_queue_keys,
        "deleted_traffic_queue_keys": deleted_traffic_queue_keys,
    }

# ===== B1) initialization block =====

def mobility_init() -> Dict[str, Any]:
    """
    Initialize mobility subsystem (Phase 2 scope).

    Responsibilities:
    - validate static assets
    - reset mobility runtime state
    - set scanners to S0_IDLE

    Does NOT:
    - start experiment
    - enqueue commands
    - run state machine

    Expected to be called before experiment start.
    """
    assets = _ensure_mobility_assets_ready()

    scanners = sorted(list(config.r.smembers(config.KEY_REGISTRY)))
    initialized = []
    skipped_not_whitelisted = []

    # Whole-lab reset semantics:
    # - cancel in-process mobility timers
    # - clear global stop latch
    # - clear pending command queues
    # - invalidate old pose before returning scanners to S0_IDLE
    for scanner in scanners:
        _cancel_runtime_timers(scanner)
 
    _save_stop(False, "")
    state_machine_test_key = getattr(
        config,
        "KEY_MOBILITY_STATE_MACHINE_TEST_ENABLED",
        f"{config.KEY_PREFIX}debug:mobility_state_machine_test_enabled",
    )
    config.r.set(state_machine_test_key, "false")
    queue_cleanup = _clear_all_command_queues()

    for scanner in scanners:
        if not config.r.hexists(config.KEY_WHITELIST_SCANNER_META, scanner):
            skipped_not_whitelisted.append(scanner)
            continue

        _clear_pending_sequence(scanner)
        _clear_outgoing_command_preview(scanner)
        _clear_pose(scanner)
        _reset_correction_counter(scanner)
        _set_state(scanner, S0_IDLE, "mobility_init")

        utility._hset_many(
            key_time(scanner),
            {
                "s1_timer_token": "",
                "s1_timer_started_at": "",
                "busy_retry_token": "",
                "busy_retry_started_at": "",
                "last_planned_command_issued_at": "",
                "policy_updated_at": "",
                "last_mobility_report_at": "",
            },
        )

        utility._hset_many(
            key_state(scanner),
            {
                "retry_count": "0",
                "collision_veto_count": "0",
                "busy_count": "0",
                "exec_fail_count": "0",
                "s2_entry_reason": "",
                "true_propagation_applied": "",
                "true_propagation_detail": "",
                "true_propagation_time": "",
                "stop_experiment": "false",
                "stop_reason": "",
                "robot_safety_state": "NORMAL",
                "need_location_retry": "false",
                "s5_runtime_safety_stop_json": "",
                "last_script_mobility_action": "",
                "last_script_mobility_args_json": "",
                "last_script_mobility_planned_json": "",
                "last_s0_command_action": "",
                "last_s0_command_args_json": "",
                "last_s0_command_at": "",
                "last_s0_rejected_action": "",
                "last_s0_rejected_args_json": "",
                "last_s0_rejected_reason": "",
                "last_s0_rejected_at": "",
            },
        )

        utility._hset_many(
            key_report(scanner),
            {
                "last_mobility_report_json": "",
                "last_10s_report_json": "",
                "last_10s_report_at": "",
            },
        )

        initialized.append(scanner)

    return {
        "status": "ok",
        "detail": "mobility subsystem initialized",
        "assets": assets,
        "initialized_count": len(initialized),
        "initialized_scanners": initialized,
        "skipped_not_whitelisted": skipped_not_whitelisted,
        "queue_cleanup": queue_cleanup,
        "global_stop_cleared": True,
        "state_machine_test_enabled": False,
        "state_machine_test_key": state_machine_test_key,
    }

def manual_resume(scanner: str) -> Dict[str, Any]:
    """
    Manual reset/recovery for one scanner.

    Responsibilities:
    - cancel active mobility timers for this scanner
    - clear this scanner's pending command queues
    - invalidate old true/planned pose
    - clear stop-related state and retry markers
    - return scanner to S0_IDLE

    Note:
    - does not reconstruct pose
    - does not restart experiment
    - mobility.report.location is required before normal state-machine movement
    """
    if not config.site_location_required():
        return {"status": "blocked", "detail": f"Mobility is not enabled at site {config.NMS_LAN_SITE}"}
    from tools.preparation.nms_preparation_gate import active
    from tools.preparation.route_truncation import records
    if scanner in records(active()):
        return {"status": "blocked", "detail": "Route already truncated for this experiment"}
    _cancel_runtime_timers(scanner)
    queue_cleanup = _clear_command_queues_for_scanner(scanner)

    _clear_pending_sequence(scanner)
    _clear_outgoing_command_preview(scanner)
    _clear_pose(scanner)
    _reset_correction_counter(scanner)

    utility._hset_many(
        key_time(scanner),
        {
            "s1_timer_token": "",
            "s1_timer_started_at": "",
            "busy_retry_token": "",
            "busy_retry_started_at": "",
        },
    )

    utility._hset_many(
        key_state(scanner),
        {
            "retry_count": "0",
            "collision_veto_count": "0",
            "busy_count": "0",
            "exec_fail_count": "0",
            "s2_entry_reason": "",
            "true_propagation_applied": "",
            "true_propagation_detail": "",
            "true_propagation_time": "",
            "stop_experiment": "false",
            "stop_reason": "",
            "need_location_retry": "false",
            "robot_safety_state": "NORMAL",
            "s5_runtime_safety_stop_json": "",
            "last_script_mobility_action": "",
            "last_script_mobility_args_json": "",
            "last_script_mobility_planned_json": "",
            "last_s0_command_action": "",
            "last_s0_command_args_json": "",
            "last_s0_command_at": "",
            "last_s0_rejected_action": "",
            "last_s0_rejected_args_json": "",
            "last_s0_rejected_reason": "",
            "last_s0_rejected_at": "",
        },
    )

    _set_state(scanner, S0_IDLE, "manual resume")

    return {
        "status": "ok",
        "scanner": scanner,
        "state": S0_IDLE,
        "detail": "manual resume complete",
        "queue_cleanup": queue_cleanup,
        "pose_cleared": True,
        "timers_cancelled": True,
    }


# ===== B2) input hook block =====

def registration_command_lock(scanner: str):
    """Serialize registration with command admission/delivery for this robot only."""
    return config.r.lock(
        f"{config.key_scanner_meta(scanner)}:registration_command_lock",
        timeout=300, blocking=False,
    )


def registration_blocks_commands(scanner: str) -> bool:
    # Missing field keeps already-registered robots and APs compatible.
    status = config.r.hget(config.key_scanner_meta(scanner), "registration_status")
    return status in ("pending", "failed")


@preparation_serialized
def on_command_issued(scanner: str, action: str, args: Dict[str, Any]) -> Dict[str, Any]:
    if not config.site_location_required():
        return {"status": "blocked", "detail": f"Mobility is not enabled at site {config.NMS_LAN_SITE}"}
    lock = registration_command_lock(scanner)
    if not lock.acquire(blocking=False):
        return {"status": "blocked", "detail": "robot registration/delivery in progress"}
    try:
        return _on_command_issued_locked(scanner, action, args)
    finally:
        lock.release()


@preparation_guarded
def _on_command_issued_locked(scanner: str, action: str, args: Dict[str, Any]) -> Dict[str, Any]:
    """
    Entry point for mobility commands from NMS.

    Current scope:
    - supports immediate execution from Swagger /cmd/_enqueue
    - routes command into S0

    Future:
    - will also be called by script / CSV loaders
    """
    if registration_blocks_commands(scanner) or _load_stop().get("stop"):
        return {"status": "blocked", "detail": "registration incomplete or experiment stopped"}
    state = _get_state(scanner)
    if state != S0_IDLE:
        utility._hset_many(
            key_state(scanner),
            {
                "state_detail": f"blocked: not idle, ({state})",
                "state_updated_at": utility.local_ts(),
            },
        )
        return {
            "status": "blocked",
            "scanner": scanner,
            "state": state,
            "detail": f"mobility command blocked in {state}",
        }

    return enter_s0idle_on_command(scanner, action, args)

def on_report_received(scanner: str) -> Dict[str, Any]:
    """
    Entry point when a mobility report is received from robot.

    Called from:
    - cmd_poll() when mobility_report_json is present

    Behavior:
    - only runs when state == S1_WAITING_REPORT
    - otherwise ignored (non-blocking)

    Starts state machine from S1.
    """    
    return process_s1_event(scanner, source="report")

def _collect_due_mobility_commands(server_now_str: str):
    server_now = utility.parse_local_dt(server_now_str)
    raw = config.r.xrange(config.KEY_MOBILITY_CMD_STREAM, count=5000)

    due = []
    seen = set()

    for xid, fields in raw:
        exec_at_s = fields.get("execute_at", "")
        if not exec_at_s:
            continue

        try:
            exec_at = utility.parse_local_dt(exec_at_s)
        except Exception:
            continue

        if exec_at > server_now:
            continue

        scanner = fields.get("scanner")
        if scanner in seen:
            continue
        seen.add(scanner)
        f2 = dict(fields)
        f2["cmd_id"] = xid
        due.append((xid, f2))

        if len(due) >= config.MOBILITY_LOOP_BATCH_LIMIT:
            break

    return due

@preparation_serialized
def _dispatch_due_mobility_command(xid: str, fields: Dict[str, str]) -> None:
    if preparation_held() or not queued_row_current(config.KEY_MOBILITY_CMD_STREAM,xid,fields):
        return
    scanner = (fields.get("scanner") or "").strip()
    lock = registration_command_lock(scanner)
    if not lock.acquire(blocking=False):
        return
    try:
        _dispatch_due_mobility_command_locked(xid, fields)
    finally:
        lock.release()


def _dispatch_due_mobility_command_locked(xid: str, fields: Dict[str, str]) -> None:
    scanner = (fields.get("scanner") or "").strip()
    action = (fields.get("action") or "").strip()

    try:
        args = json.loads(fields.get("args_json") or "{}")
        if not isinstance(args, dict):
            args = {}
    except Exception:
        args = {}

    if registration_blocks_commands(scanner) or _load_stop().get("stop"):
        return
    from tools.preparation.nms_preparation_gate import active
    from tools.preparation.route_truncation import retired
    if retired(active(), scanner):
        return
    if _get_state(scanner) != S0_IDLE and action == "mobility.move2scan":
        # A late row waits in its original stream position through S1..S6.
        return
    if _get_state(scanner) == S0_IDLE:
        if not link.poll_fresh(scanner):
            return  # Idle absence is allowed; keep the original row and its order.
        # An idle robot has no issued movement whose link deadline is running.
        config.r.hdel(key_time(scanner), "communication_deadline")
    result = _on_command_issued_locked(scanner, action, args)

    status = str(result.get("status") or "").strip().lower()

    # Keep only when scanner is temporarily not ready.
    # Any non-blocked result means the mobility subsystem consumed the row.
    if status != "blocked":
        try:
            config.r.xdel(config.KEY_MOBILITY_CMD_STREAM, xid)
        except Exception:
            pass

@preparation_serialized
def _check_participant_links(now):
    if _load_stop().get("stop"):
        return
    for _, record in config.r.xrange(config.KEY_EXPERIMENT_REGISTRY):
        if (record.get("state") != "registered" or
                not record["start_at"] <= now <= record["end_at"]):
            continue
        for scanner in json.loads(record.get("mobility_scanners_json", "[]")):
            # Preserve bounded link/report handling only for work already admitted.
            # Registration and idle absence do not start a failure countdown.
            if _get_state(scanner) in (S0_IDLE, "s7stopped"):
                continue
            key = key_time(scanner)
            status = link.disposition(scanner, key, "communication_deadline")
            if status == "expired":
                from m8mobility_state import S7_STOPPED, s7stopped
                _set_state(scanner, S7_STOPPED, "communication_timeout: robot polls absent")
                s7stopped(scanner)
                return


async def _mobility_loop() -> None:
    if not config.site_location_required():
        return
    import time
    next_check = 0
    while True:
        try:
            server_now_str = utility.local_ts()
            if time.monotonic() >= next_check:
                next_check = time.monotonic() + config.MOBILITY_LINK_CHECK_SEC
                _check_participant_links(server_now_str)
            from tools.preparation.route_truncation import settle
            settle()
            due = _collect_due_mobility_commands(server_now_str)

            # Oldest due command per robot first. A reconnect halfway through
            # a batch must not release a later row ahead of the held row.
            seen = set()
            for xid, fields in due:
                scanner = fields.get("scanner")
                if scanner in seen:
                    continue
                seen.add(scanner)
                try:
                    _dispatch_due_mobility_command(xid, fields)
                except Exception:
                    pass
        except Exception:
            pass

        await asyncio.sleep(config.MOBILITY_LOOP_EVERY_SEC)
        
                
# ===== B3) state control block =====

def should_block_command(category: str) -> bool:
    stop = _load_stop()
    if not stop.get("stop"):
        return False
    return (category or "").lower() != "av"


# ===== B4) API endpoint block for visibility =====

@router.post("/mobility/init", tags=["8 Mobility"])
def api_mobility_init() -> Dict[str, Any]:
    preparation_require_manual()
    from tools.preparation.nms_preparation_gate import active
    from tools.preparation.route_truncation import records
    if records(active()):
        return {"status": "blocked", "detail": "End this experiment before resetting mobility"}
    return mobility_init()


@router.post("/mobility/manual_resume/{scanner}", tags=["8 Mobility"])
def api_mobility_manual_resume(scanner: str) -> Dict[str, Any]:
    preparation_require_manual()
    return manual_resume(scanner)


@router.get("/mobility/state/{scanner}", tags=["8 Mobility"])
def api_mobility_state(scanner: str) -> Dict[str, Any]:
    state = _get_state(scanner)
    stop = _load_stop()

    return {
        "scanner": scanner,
        "state": state,
        "state_detail": utility._hget(key_state(scanner), "state_detail", ""),
        "state_updated_at": utility._hget(key_state(scanner), "state_updated_at", ""),
        "stop": stop,
        "correction_attempt_count": utility._hget(key_state(scanner), "correction_attempt_count", ""),
    }


@router.get("/mobility/debug/{scanner}", tags=["8 Mobility"])
def api_mobility_debug(scanner: str) -> Dict[str, Any]:
    return {
        "scanner": scanner,
        "state": config.r.hgetall(key_state(scanner)),
        "time": config.r.hgetall(key_time(scanner)),
        "report": config.r.hgetall(key_report(scanner)),
        "pose": config.r.hgetall(key_pose(scanner)),
    }
