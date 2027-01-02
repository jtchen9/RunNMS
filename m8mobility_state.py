"""
Mobility subsystem state logic.

Division rule:
- State orchestration lives here, in state order.
- Shared services are imported from mobility-specific service files.
- No wildcard imports.
"""
import json
from typing import Dict, Any, Optional
import math
from tools.preparation.nms_preparation_gate import guarded_mobility as preparation_guarded
import threading
import uuid
import re
import sys
from pathlib import Path
import config
import utility
import m8mobility_link as link
from tools import move2scan

from preferred_direction_helper import (
    lookup_preferred_direction,
)
from robot_location_helper.api import solve_guarded_location
from robot_location_helper import (
    RareCaseLogger,
    collect_rare_case_reasons,
    decide_followup_correction,
    solve_robot_location,
)

from m8mobility_command_model import _angle_diff_deg, _build_command_from_true_to_target, _circular_mean_deg
from m8mobility_state_store import (
    _reset_correction_counter, key_state, key_time, key_pose, _set_state, _load_stop, _save_stop, _is_anchor_fresh,
    _load_report_json, _save_policy_time, _save_pending_sequence, _clear_pending_sequence,
    _load_pending_sequence, _save_last_issued_command, _save_outgoing_command_preview,
    _clear_outgoing_command_preview, _inc_correction_counter,
    _get_correction_counter, _update_10s_report, _load_true, _load_planned, _save_planned, _is_loc_ok
)
from m8mobility_pose import (
    _apply_mobility_command_to_pose, _pose_error
)
from m8mobility_map import _is_path_clear, _is_path_clear_debug
from m8mobility_trace import (
    append_trace_event,
    compact_pose,
    endpoint_comparison,
    new_trace_id,
    preferred_heading_comparison,
)


def _ensure_common_checkers_on_path() -> None:
    """
    Allow production runtime modules at the NMS root to import the shared
    checker safety core under sitemap/CommonCheckers.
    """
    root = Path(getattr(config, "MOBILITY_SITEMAP_ROOT", Path(".") / "sitemap"))
    common_dir = root / "CommonCheckers"
    common_s = str(common_dir)
    if common_dir.exists() and common_s not in sys.path:
        sys.path.insert(0, common_s)


_ensure_common_checkers_on_path()

from checker.static_safety_core import (  # type: ignore # noqa: E402
    bump_guard_crossing_issues,
    macro_planned_pose,
    macro_planned_pose_from_current,
    macro_start_pose_issues,
    ramp_restriction_movement_issues,
)
from m8mobility_command_model import (
    _normalize_mobility_command,
    _build_turn_only_command, _build_turn_move_turn_forward_command,
    _propagate_true_by_last_command, _should_propagate_true
)

# ===== state constants =====

S0_IDLE = "s0idle"
S1_WAITING_REPORT = "s1waiting_report"
S2_EVALUATING_POLICY = "s2evaluating_policy"
S3_SOLVING_TRUE_LOCATION = "s3solving_true_location"
S4_WAITING_LOCATION_RETRY = "s4waiting_location_retry"
S5_COMPUTING_CORRECTION = "s5computing_correction"
S6_ISSUING_CORRECTION = "s6issuing_correction"
S7_STOPPED = "s7stopped"

VALID_STATES = {
    S0_IDLE,
    S1_WAITING_REPORT,
    S2_EVALUATING_POLICY,
    S3_SOLVING_TRUE_LOCATION,
    S4_WAITING_LOCATION_RETRY,
    S5_COMPUTING_CORRECTION,
    S6_ISSUING_CORRECTION,
    S7_STOPPED,
}


# ===== policy thresholds =====

VISIBILITY_TURN_LIMIT = 1
VISIBILITY_TURN_ANGLE_DEG = 90.0
UNEXPECTED_EVENT_SUM_LIMIT = 2
IMMEDIATE_STOP_ERROR_CODES = {
    "TOF_SENSOR_FAIL",
    "BAD_COMMAND_ARGS",
    "UNEXPECTED_EXCEPTION",
}
RECOVERABLE_ERROR_CODES = {
    "MOVE_EXEC_FAIL",
    "TURN_EXEC_FAIL",
    "LOCATION_CAPTURE_FAIL",
}
NO_TAG_OK_CODES = {
    "NO_TAG_VISIBLE",
}
COLLISION_ERROR_CODES = {
    "COLLISION_BLOCKED_AT_START",
    "COLLISION_STOP_DURING_MOVE",
}

MULTI_TAG_POS_THRESH_M = 0.5
MULTI_TAG_HEADING_THRESH_DEG = 20.0

CORRECTION_ATTEMPT_LIMIT = 1

S1_REPORT_TIMEOUT_SEC = 90
S1_EVENT_LOCK_TTL_SEC = 10
_S1_TIMERS: Dict[str, threading.Timer] = {}

MOBILITY_BUSY_RETRY_WAIT_SEC = 5
_BUSY_RETRY_TIMERS: Dict[str, threading.Timer] = {}

_RARE_LOCATION_LOGGER = RareCaseLogger(
    Path(__file__).resolve().parent
    / "locationSolver"
    / "output"
    / "rare_location_cases.jsonl"
)


# ===== helper =====

def _get_state(scanner: str) -> str:
    s = utility._hget(key_state(scanner), "state", S0_IDLE)
    return s if s in VALID_STATES else S0_IDLE


def _trace_active_id(scanner: str) -> str:
    try:
        return str(
            utility._hget(key_state(scanner), "active_command_trace_id", "")
            or ""
        )
    except Exception:
        return ""


def _trace_active_snapshot(scanner: str) -> Dict[str, Any]:
    try:
        raw = utility._hget(
            key_state(scanner),
            "active_command_trace_snapshot_json",
            "",
        )
        value = json.loads(raw) if str(raw or "").strip() else {}
        return value if isinstance(value, dict) else {}
    except Exception:
        return {}


def _trace_save_active(
    scanner: str,
    *,
    trace_id: str,
    snapshot: Dict[str, Any],
) -> None:
    try:
        utility._hset_many(
            key_state(scanner),
            {
                "active_command_trace_id": trace_id,
                "active_command_trace_snapshot_json": snapshot,
                "active_command_trace_updated_at": utility.local_ts(),
            },
        )
    except Exception:
        pass


def _trace_begin_direct_command(
    scanner: str,
    *,
    action: str,
    args: Dict[str, Any],
    source: str,
) -> str:
    """Start correlation for a command issued outside S5/S6; never affects flow."""
    try:
        return _trace_begin_direct_command_impl(
            scanner,
            action=action,
            args=args,
            source=source,
        )
    except Exception:
        return ""


def _trace_begin_direct_command_impl(
    scanner: str,
    *,
    action: str,
    args: Dict[str, Any],
    source: str,
) -> str:
    trace_id = new_trace_id(scanner)
    snapshot = {
        "command_kind": "direct_or_recovery",
        "source": source,
        "action": action,
        "args": args or {},
        "start_pose": compact_pose(_load_true(scanner)),
    }
    _trace_save_active(
        scanner,
        trace_id=trace_id,
        snapshot=snapshot,
    )
    append_trace_event(
        event="direct_command_prepared",
        scanner=scanner,
        trace_id=trace_id,
        data=snapshot,
    )
    return trace_id


def _trace_followup_decision(
    scanner: str,
    *,
    true_loc: Dict[str, Any],
    planned_loc: Dict[str, Any],
    error: Dict[str, Any],
    correction_count: int,
    decision: Dict[str, Any],
    outcome: str,
    detail: str,
) -> None:
    """Log one S5 disposition for the command whose report S3 just solved."""
    try:
        _trace_followup_decision_impl(
            scanner,
            true_loc=true_loc,
            planned_loc=planned_loc,
            error=error,
            correction_count=correction_count,
            decision=decision,
            outcome=outcome,
            detail=detail,
        )
    except Exception:
        pass


def _trace_followup_decision_impl(
    scanner: str,
    *,
    true_loc: Dict[str, Any],
    planned_loc: Dict[str, Any],
    error: Dict[str, Any],
    correction_count: int,
    decision: Dict[str, Any],
    outcome: str,
    detail: str,
) -> None:
    trace_id = _trace_active_id(scanner)
    snapshot = _trace_active_snapshot(scanner)
    start_pose = snapshot.get("start_pose") or {}
    expected_pose = snapshot.get("simulated_endpoint") or {}
    issued_args = snapshot.get("args") or {}
    comparison = endpoint_comparison(
        start_pose=start_pose,
        expected_pose=expected_pose,
        actual_pose=true_loc,
        commanded_distance_m=float(issued_args.get("distance_m", 0.0) or 0.0),
    )
    solved_summary = _trace_location_summary(true_loc)
    preferred_comparison = preferred_heading_comparison(
        preferred_heading_deg=snapshot.get("preferred_heading_deg"),
        actual_heading_deg=true_loc.get("heading_deg"),
    )
    preferred_comparison.update(
        {
            "lut_effective_good_count": snapshot.get(
                "preferred_direction", {}
            ).get("effective_good_count"),
            "actual_observed_tag_count": len(
                solved_summary.get("tags_observed") or []
            ),
            "actual_layer1_usable_tag_count": len(
                solved_summary.get("tags_layer1_usable") or []
            ),
            "actual_used_tag_count": len(
                solved_summary.get("tags_used") or []
            ),
            "actual_tags_observed": solved_summary.get("tags_observed") or [],
            "actual_tags_layer1_usable": (
                solved_summary.get("tags_layer1_usable") or []
            ),
            "actual_tags_used": solved_summary.get("tags_used") or [],
        }
    )
    append_trace_event(
        event="s5_followup_decision",
        scanner=scanner,
        trace_id=trace_id,
        data={
            "correction_attempt_count": correction_count,
            "planned_pose": compact_pose(planned_loc),
            "solved_true_pose": solved_summary,
            "pose_error_to_planned": error,
            "followup_decision": decision,
            "outcome": outcome,
            "detail": detail,
            "comparison": comparison,
            "preferred_heading_evaluation": preferred_comparison,
            "command_snapshot": snapshot,
        },
    )


def _trace_location_summary(loc: Dict[str, Any]) -> Dict[str, Any]:
    try:
        return _trace_location_summary_impl(loc)
    except Exception as exc:
        return {"trace_summary_error": f"{type(exc).__name__}: {exc}"[:300]}


def _trace_location_summary_impl(loc: Dict[str, Any]) -> Dict[str, Any]:
    confidence = loc.get("confidence") or {}
    diagnostics = loc.get("diagnostics") or {}
    active = loc.get("active_components") or {}
    pass1 = loc.get("pass1") or {}
    return {
        "location_ok": bool(loc.get("location_ok")),
        "source": str(loc.get("source") or ""),
        "detail": str(loc.get("detail") or ""),
        "x_m": loc.get("x_m"),
        "y_m": loc.get("y_m"),
        "heading_deg": loc.get("heading_deg"),
        "pass1_pose": {
            "x_m": pass1.get("x_m"),
            "y_m": pass1.get("y_m"),
            "heading_deg": pass1.get("heading_deg"),
        },
        "confidence_level": str(confidence.get("level") or ""),
        "confidence_warning_codes": list(confidence.get("warning_codes") or []),
        "tags_observed": list(loc.get("tags_observed") or []),
        "tags_layer1_usable": list(loc.get("tags_layer1_usable") or []),
        "tags_used": list(loc.get("tags_used") or []),
        "active_components": {
            "distance": active.get("distance"),
            "angle": active.get("angle"),
            "yaw": active.get("yaw"),
        },
        "pass1_to_final_shift_m": diagnostics.get("pass1_to_final_shift_m"),
        "pass1_to_final_heading_shift_deg": diagnostics.get(
            "pass1_to_final_heading_shift_deg"
        ),
        "final_normalized_rms": diagnostics.get("final_normalized_rms"),
        "rare_case_reasons": list(loc.get("rare_case_reasons") or []),
    }


def _trace_record_s5_command(
    scanner: str,
    *,
    true_loc: Dict[str, Any],
    planned_loc: Dict[str, Any],
    motion_target: Dict[str, Any],
    action: str,
    args: Dict[str, Any],
    simulated_endpoint: Dict[str, Any],
    correction_detail: Dict[str, Any],
    path_summary: Dict[str, Any],
) -> str:
    try:
        return _trace_record_s5_command_impl(
            scanner,
            true_loc=true_loc,
            planned_loc=planned_loc,
            motion_target=motion_target,
            action=action,
            args=args,
            simulated_endpoint=simulated_endpoint,
            correction_detail=correction_detail,
            path_summary=path_summary,
        )
    except Exception:
        return ""


def _trace_record_s5_command_impl(
    scanner: str,
    *,
    true_loc: Dict[str, Any],
    planned_loc: Dict[str, Any],
    motion_target: Dict[str, Any],
    action: str,
    args: Dict[str, Any],
    simulated_endpoint: Dict[str, Any],
    correction_detail: Dict[str, Any],
    path_summary: Dict[str, Any],
) -> str:
    trace_id = new_trace_id(scanner)
    planned_error = _pose_error(simulated_endpoint, planned_loc)
    preferred_raw = correction_detail.get("preferred_direction") or {}
    if not isinstance(preferred_raw, dict):
        preferred_raw = {}
    snapshot = {
        "command_kind": "s5_movement",
        "start_pose": compact_pose(true_loc),
        "planned_pose": compact_pose(planned_loc),
        "motion_target": compact_pose(motion_target),
        "action": action,
        "args": args,
        "simulated_endpoint": compact_pose(simulated_endpoint),
        "simulated_endpoint_to_planned_error": planned_error,
        "initial_script_execution": correction_detail.get(
            "initial_script_execution"
        ),
        "correction_attempt_count": correction_detail.get(
            "correction_attempt_count"
        ),
        "travel_heading_deg": correction_detail.get("travel_heading_deg"),
        "preferred_heading_deg": motion_target.get("heading_deg"),
        "preferred_direction": {
            key: preferred_raw.get(key)
            for key in (
                "ok",
                "preferred_heading_deg",
                "x_m",
                "y_m",
                "grid_x_index",
                "grid_y_index",
                "grid_x_m",
                "grid_y_m",
                "status_code",
                "score",
                "effective_good_count",
                "geometry_span_deg",
                "table_version",
            )
        },
        "path_summary": path_summary,
    }
    _trace_save_active(
        scanner,
        trace_id=trace_id,
        snapshot=snapshot,
    )
    append_trace_event(
        event="s5_command_computed",
        scanner=scanner,
        trace_id=trace_id,
        data=snapshot,
    )
    return trace_id


def _log_location_rare_case_noexcept(
    scanner: str,
    *,
    reasons: list[str],
    location_result: Dict[str, Any],
    correction_decision: Optional[Dict[str, Any]] = None,
    context: Optional[Dict[str, Any]] = None,
) -> None:
    """
    Explicit sparse logging only.

    Logging failure must never change mobility behavior.
    """
    if not reasons:
        return

    try:
        visible = _s3_extract_visible_tags(scanner)

        _RARE_LOCATION_LOGGER.log_if_rare(
            reasons=reasons,
            scanner=scanner,
            visible_tags=visible,
            location_result=location_result,
            correction_decision=correction_decision,
            context=context or {},
        )
    except Exception:
        pass


# ===== s0idle =====

def s0idle(scanner: str) -> Dict[str, Any]:
    return {"state": S0_IDLE, "status": "ok", "detail": "idle"}


def _is_site_macro_action(action: str) -> bool:
    return str(action or "").strip() in set(
        getattr(config, "MOBILITY_SITE_MACRO_ACTIONS", set())
    )


def _s0_begin_command_diagnostics(
    scanner: str,
    action: str,
    args: Dict[str, Any],
) -> None:
    """Start a fresh diagnostic record for every command presented to S0."""
    config.r.hset(key_time(scanner), "matched_terminal_report", "0")
    utility._hset_many(
        key_state(scanner),
        {
            "s5_runtime_safety_stop_json": "",
            "last_s0_command_action": action,
            # Preserve the full admitted leg across later reports and corrections.
            "last_s0_start_json": _load_true(scanner),
            "last_s0_target_json": "",
            "last_s0_command_args_json": args or {},
            "last_s0_command_at": utility.local_ts(),
            "last_s0_rejected_action": "",
            "last_s0_rejected_args_json": "",
            "last_s0_rejected_reason": "",
            "last_s0_rejected_at": "",
        },
    )


def _s0_record_rejection(scanner: str, detail: str) -> None:
    """Record an S0 rejection without changing last accepted-script fields."""
    state_hash = key_state(scanner)
    utility._hset_many(
        state_hash,
        {
            "last_s0_rejected_action": utility._hget(
                state_hash, "last_s0_command_action", ""
            ),
            "last_s0_rejected_args_json": utility._hget(
                state_hash, "last_s0_command_args_json", ""
            ),
            "last_s0_rejected_reason": str(detail or "")[:300],
            "last_s0_rejected_at": utility.local_ts(),
        },
    )


def _s0_stop_for_macro(scanner: str, detail: str) -> Dict[str, Any]:
    _s0_record_rejection(scanner, detail)
    _clear_pending_sequence(scanner)
    _clear_outgoing_command_preview(scanner)
    _clear_s0_command_arg_overrides(scanner)
    _set_state(scanner, S7_STOPPED, detail)
    return s7stopped(scanner)


def _s0_stop_for_bad_script_action(scanner: str, action: str) -> Dict[str, Any]:
    detail = f"{action} is not accepted as a script-level S0 command"
    _s0_record_rejection(scanner, detail)
    _clear_pending_sequence(scanner)
    _clear_outgoing_command_preview(scanner)
    _clear_s0_command_arg_overrides(scanner)
    _set_state(
        scanner,
        S7_STOPPED,
        detail,
    )
    return s7stopped(scanner)


def _is_script_blocked_action(action: str) -> bool:
    return str(action or "").strip() in set(
        getattr(config, "MOBILITY_SCRIPT_BLOCKED_ACTIONS", set())
    )


def _load_runtime_site_policy_json(filename: str) -> Dict[str, Any]:
    """
    Best-effort runtime loader for sitemap site policy JSON files.

    Runtime must keep working if a policy file is temporarily missing, so callers
    provide fallback behavior.
    """
    try:
        path = (
            Path(config.mobility_site_dir())
            / "script_authoring"
            / "config"
            / filename
        )
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _load_runtime_macro_cfg_by_action() -> Dict[str, Any]:
    """
    Runtime macro policy source of truth.

    Prefer sitemap/DemoRoom/script_authoring/config/macro_policy.json so runtime
    stays aligned with preflight. Fall back to config.MOBILITY_BUMP_CROSSING_MACROS
    for compatibility during bring-up.
    """
    policy = _load_runtime_site_policy_json("macro_policy.json")
    macros = policy.get("macros") if isinstance(policy, dict) else None
    if isinstance(macros, dict) and macros:
        return dict(macros)

    return dict(getattr(config, "MOBILITY_BUMP_CROSSING_MACROS", {}) or {})


def _load_runtime_ramp_policy() -> Dict[str, Any]:
    """Return the authoritative site ramp/macro policy."""
    return _load_runtime_site_policy_json("macro_policy.json")


def _runtime_issue_message(issue: Dict[str, Any]) -> str:
    code = str(issue.get("code") or "RUNTIME_SAFETY_ISSUE")
    msg = str(issue.get("message") or "").strip()
    if msg:
        return f"{code}: {msg}"
    return code


def _save_s0_command_arg_overrides(
    scanner: str,
    overrides: Dict[str, Any],
    reason: str = "",
) -> None:
    utility._hset_many(
        key_state(scanner),
        {
            "s0_command_arg_overrides_json": overrides or {},
            "s0_command_arg_overrides_reason": reason,
        },
    )


def _load_s0_command_arg_overrides(scanner: str) -> Dict[str, Any]:
    raw = utility._hget(key_state(scanner), "s0_command_arg_overrides_json", "")
    if not str(raw or "").strip():
        return {}
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _clear_s0_command_arg_overrides(scanner: str) -> None:
    utility._hset_many(
        key_state(scanner),
        {
            "s0_command_arg_overrides_json": "",
            "s0_command_arg_overrides_reason": "",
        },
    )


def _load_site_macro_context(scanner: str) -> Dict[str, Any]:
    raw = utility._hget(key_state(scanner), "site_macro_context_json", "")
    if not str(raw or "").strip():
        return {}
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_site_macro_context(scanner: str, context: Dict[str, Any]) -> None:
    utility._hset_many(
        key_state(scanner),
        {
            "site_macro_context_json": context or {},
            "site_macro_active": "true" if context else "false",
            "site_macro_phase": str((context or {}).get("phase") or ""),
        },
    )


def _clear_site_macro_context(scanner: str) -> None:
    """Clear successful/obsolete macro transaction state, not trace history."""
    utility._hset_many(
        key_state(scanner),
        {
            "site_macro_context_json": "",
            "site_macro_active": "false",
            "site_macro_phase": "",
            "last_site_macro_action": "",
            "last_site_macro_start_error_m": "",
            "last_site_macro_start_error_x_m": "",
            "last_site_macro_start_error_y_m": "",
            "last_site_macro_planned_json": "",
            "last_site_macro_move_profile": "",
        },
    )


def _site_macro_active(scanner: str) -> bool:
    return bool(_load_site_macro_context(scanner))


def _update_site_macro_phase(scanner: str, phase: str, **updates: Any) -> Dict[str, Any]:
    context = _load_site_macro_context(scanner)
    if not context:
        return {}
    context.update(updates)
    context["phase"] = str(phase)
    _save_site_macro_context(scanner, context)
    return context


def _site_macro_landing_issue(
    true_loc: Dict[str, Any],
    macro_cfg: Dict[str, Any],
) -> str:
    gate = dict(macro_cfg.get("landing_gate", {}) or {})
    try:
        axis = str(gate["axis"]).strip().lower()
        operator = str(gate["operator"]).strip()
        threshold = float(gate["threshold_m"])
        value = float(true_loc[f"{axis}_m"])
    except Exception as e:
        return f"invalid landing_gate policy: {type(e).__name__}: {e}"

    passed = (
        (operator == ">" and value > threshold)
        or (operator == "<" and value < threshold)
    )
    if passed:
        return ""
    return (
        f"macro landing gate failed: {axis}_m={value:.3f} "
        f"does not satisfy {operator} {threshold:.3f}"
    )


def _s0_move_planned_pose_from_args(
    scanner: str,
    args: Dict[str, Any],
) -> Dict[str, Any]:
    planned = _s0_init_planned(scanner)
    args = args or {}

    has_abs_xy = (
        ("x_m" in args and "y_m" in args)
        or ("target_x_m" in args and "target_y_m" in args)
    )
    has_delta_xy = "dx_m" in args or "dy_m" in args

    if has_abs_xy and has_delta_xy:
        raise ValueError("mobility.move must use either absolute x/y or dx/dy, not both")

    if has_abs_xy:
        x_m = float(args.get("x_m", args.get("target_x_m")))
        y_m = float(args.get("y_m", args.get("target_y_m")))
    elif has_delta_xy:
        x_m = float(planned["x_m"]) + float(args.get("dx_m", 0.0) or 0.0)
        y_m = float(planned["y_m"]) + float(args.get("dy_m", 0.0) or 0.0)
    else:
        raise ValueError("mobility.move requires x_m/y_m, target_x_m/target_y_m, or dx_m/dy_m")

    heading_deg = (
        utility._deg_norm_360(float(args["heading_deg"]))
        if "heading_deg" in args
        else utility._deg_norm_360(float(planned["heading_deg"]))
    )

    return {
        "location_ok": True,
        "x_m": x_m,
        "y_m": y_m,
        "heading_deg": heading_deg,
    }


def _s0_enter_mobility_move(scanner: str, args: Dict[str, Any], *, action="mobility.move") -> Dict[str, Any]:
    _clear_site_macro_context(scanner)
    start_planned = _s0_init_planned(scanner)
    new_planned = _s0_move_planned_pose_from_args(scanner, args)
    if action == move2scan.ACTION:
        move2scan.begin(scanner, args, new_planned)

    # Runtime bump guard check for semantic mobility.move.
    #
    # The static restriction map still runs later in S5. This S0 check adds the
    # new rule that a normal semantic mobility.move may not cross the bump guard
    # rectangle; only mobility.in2out/out2in macros may do so.
    bump_issues = bump_guard_crossing_issues(
        start_pose=start_planned,
        end_pose=new_planned,
        bump_guard_zones=_load_runtime_ramp_policy(),
    )
    if bump_issues:
        return _s0_stop_for_bad_script_action(
            scanner,
            _runtime_issue_message(bump_issues[0]),
        )

    utility._hset_json(key_state(scanner), "last_s0_target_json", new_planned)
    _save_planned(scanner, new_planned)

    _clear_pending_sequence(scanner)
    _clear_outgoing_command_preview(scanner)
    _clear_s0_command_arg_overrides(scanner)
    _reset_correction_counter(scanner)

    utility._hset_many(
        key_state(scanner),
        {
            "last_script_mobility_action": action,
            "last_script_mobility_args_json": args or {},
            "last_script_mobility_planned_json": new_planned,
        },
    )

    _set_state(scanner, S5_COMPUTING_CORRECTION, f"script accepted: {action}")
    return run_state_machine(scanner)


def _s0_enter_site_macro(scanner: str, action: str, args: Dict[str, Any]) -> Dict[str, Any]:
    action = str(action or "").strip()
    macro_cfg = dict(_load_runtime_macro_cfg_by_action().get(action) or {})

    if not macro_cfg:
        return _s0_stop_for_macro(
            scanner,
            f"unknown site mobility macro: {action}",
        )

    semantic_args = dict(args or {})
    semantic_args.pop("_experiment", None)
    if semantic_args:
        return _s0_stop_for_macro(
            scanner,
            f"{action} does not accept arguments in macro v1",
        )

    try:
        move_profile = str(macro_cfg["move_profile"]).strip()
        if move_profile not in {"bump_crossing_up", "bump_crossing_down"}:
            raise ValueError(f"unsupported move_profile={move_profile!r}")
        float(macro_cfg["distance_m"])
        float(macro_cfg["target_heading_deg"])
        float(macro_cfg["runtime_tolerance_x_m"])
        float(macro_cfg["runtime_tolerance_y_m"])
        pre_turn_compensation_deg = float(
            macro_cfg.get("pre_turn_compensation_deg", 0.0)
        )
        if (
            not math.isfinite(pre_turn_compensation_deg)
            or abs(pre_turn_compensation_deg) > 30.0
        ):
            raise ValueError(
                "pre_turn_compensation_deg must be finite and within [-30, 30]"
            )
    except Exception as e:
        return _s0_stop_for_macro(
            scanner,
            f"{action} macro config invalid: {type(e).__name__}: {e}",
        )

    # The immediately preceding reserved mobility.move owns launch positioning,
    # correction, and its final AprilTag report. Reuse that accepted pose here;
    # do not add another turn/report cycle before the crossing.
    true_loc = _load_true(scanner)
    if not _is_loc_ok(true_loc):
        return _s0_stop_for_macro(scanner, f"{action} requires an accepted launch pose")

    launch_pose_source = str(true_loc.get("source") or "").strip().lower()
    if launch_pose_source not in {"apriltag", "apriltag_componentwise"}:
        return _s0_stop_for_macro(scanner, f"{action} requires an AprilTag-derived launch pose")

    start_issues = macro_start_pose_issues(true_loc, macro_cfg, runtime=True)
    if start_issues:
        return _s0_stop_for_macro(
            scanner,
            f"{action} runtime launch check failed: {_runtime_issue_message(start_issues[0])}",
        )

    try:
        planned = {
            "location_ok": True,
            **macro_planned_pose_from_current(true_loc, macro_cfg),
        }
    except Exception as e:
        return _s0_stop_for_macro(
            scanner,
            f"{action} runtime target calculation failed: {type(e).__name__}: {e}",
        )

    dx = float(true_loc["x_m"]) - float(macro_cfg["start_x_m"])
    dy = float(true_loc["y_m"]) - float(macro_cfg["start_y_m"])

    _clear_pending_sequence(scanner)
    _clear_outgoing_command_preview(scanner)
    _clear_s0_command_arg_overrides(scanner)
    _reset_correction_counter(scanner)
    _save_site_macro_context(scanner, {
        "action": action,
        "phase": "crossing_ready",
        "macro_cfg": macro_cfg,
        "crossing_profile": move_profile,
        "runtime_start": true_loc,
        "planned_target": planned,
        "start_error_x_m": dx,
        "start_error_y_m": dy,
    })
    utility._hset_json(key_state(scanner), "last_s0_target_json", planned)
    _save_planned(scanner, planned)
    _save_s0_command_arg_overrides(
        scanner,
        {
            "move_profile": move_profile,
            "pre_turn_compensation_deg": pre_turn_compensation_deg,
        },
        f"site_macro_initial_crossing:{action}",
    )
    utility._hset_many(
        key_state(scanner),
        {
            "last_site_macro_action": action,
            "last_site_macro_start_error_m": f"{math.hypot(dx, dy):.6f}",
            "last_site_macro_start_error_x_m": f"{dx:.6f}",
            "last_site_macro_start_error_y_m": f"{dy:.6f}",
            "last_site_macro_planned_json": planned,
            "last_site_macro_move_profile": move_profile,
        },
    )
    _set_state(scanner, S5_COMPUTING_CORRECTION, f"site macro launch pose accepted: {action}")
    return run_state_machine(scanner)

def enter_s0idle_on_command(scanner: str, action: str, args: Dict[str, Any]) -> Dict[str, Any]:
    """
    Entry point for script command (mobility category).

    Responsibilities:
    1) initialize planned location from current true location
    2) reset correction counter
    3) enter S5 → S6 to construct and issue command

    Notes:
    - command emission is handled in S6 via normal command stream
    - no direct queue logic here
    """
    action = str(action or "").strip()
    args = args or {}
    from tools.mechanical_workload import scope
    utility._hset_json(key_state(scanner), "workload_scope_json", scope(scanner, args))
    if action != move2scan.ACTION and move2scan.current(scanner):
        move2scan.clear(scanner)
    _s0_begin_command_diagnostics(scanner, action, args)

    stop = _load_stop()
    if stop.get("stop"):
        detail = stop.get("reason", "")
        _s0_record_rejection(scanner, detail)
        _set_state(scanner, S7_STOPPED, detail)
        return s7stopped(scanner)

    try:
        # ---------------------------------------------------------
        # Step 1: block low-level / obsolete script commands
        # ---------------------------------------------------------
        if _is_script_blocked_action(action):
            return _s0_stop_for_bad_script_action(scanner, action)

        # ---------------------------------------------------------
        # Step 2: NMS-only site macro commands
        # ---------------------------------------------------------
        # These commands are script-level semantics. S0 validates/adapts them
        # into planned_location_json, then S5 computes the low-level command.
        if _is_site_macro_action(action):
            return _s0_enter_site_macro(scanner, action, args)

        # A successfully completed macro must leave no transaction context for
        # an unrelated later script command.
        _clear_site_macro_context(scanner)

        # ---------------------------------------------------------
        # Step 3: semantic script move command
        # ---------------------------------------------------------
        # mobility.move updates planned x/y. If heading_deg is omitted, planned
        # heading is preserved. S5 computes the robot-understandable command.
        if action in ("mobility.move", move2scan.ACTION):
            return _s0_enter_mobility_move(scanner, args, action=action)

        # ---------------------------------------------------------
        # Step 4: normalize remaining regular mobility command
        # ---------------------------------------------------------
        action, args = _normalize_mobility_command(action, args)

        # ---------------------------------------------------------
        # Step 3A: location precondition command
        # ---------------------------------------------------------
        # mobility.report.location is not a movement intent.  It must not
        # advance planned_location_json and it must not trigger S5 correction
        # from a stale planned pose.  It is used to refresh true_location_json.
        # S3 initializes planned=true only when planned_location_json is missing.
        if action == "mobility.report.location":
            _clear_pending_sequence(scanner)
            _clear_outgoing_command_preview(scanner)
            _clear_s0_command_arg_overrides(scanner)
            _reset_correction_counter(scanner)

            _trace_begin_direct_command(
                scanner,
                action=action,
                args=args,
                source="location_precondition",
            )

            _save_outgoing_command_preview(
                scanner,
                action=action,
                args=args,
                source="location_precondition",
            )
            issued_at = _save_last_issued_command(
                scanner,
                action=action,
                args=args,
            )

            _set_state(scanner, S1_WAITING_REPORT, "location precondition issued")
            _start_s1_timer(scanner)

            return {
                "state": S1_WAITING_REPORT,
                "status": "ok",
                "detail": "location precondition issued",
                "issued_command": {
                    "action": action,
                    "args": args,
                },
                "issued_at": issued_at,
            }

        # ---------------------------------------------------------
        # Step 2B: update planned location (script movement intent only)
        # ---------------------------------------------------------
        planned = _s0_init_planned(scanner)
        new_planned = _apply_mobility_command_to_pose(planned, action, args)
        _save_planned(scanner, new_planned)
        _clear_s0_command_arg_overrides(scanner)

        # ---------------------------------------------------------
        # Step 3: reset correction counter for this new script command
        # Counter semantics:
        #   -1 : no command issued yet
        #    0 : initial modified command already issued
        #   >=1: true correction attempts
        # ---------------------------------------------------------
        _reset_correction_counter(scanner)

        # ---------------------------------------------------------
        # Step 4: transition to S5
        # S0 does NOT issue commands anymore.
        # S5/S6 now own command computation + issuance.
        # ---------------------------------------------------------
        _set_state(scanner, S5_COMPUTING_CORRECTION, f"script accepted: {action}")
        return run_state_machine(scanner)

    except Exception as e:
        detail = f"s0 stop: {e}"
        _s0_record_rejection(scanner, detail)
        _set_state(scanner, S7_STOPPED, detail)
        return s7stopped(scanner)

def _s0_init_planned(scanner: str) -> Dict[str, Any]:
    planned = _load_planned(scanner)
    if _is_loc_ok(planned):
        return planned

    true_loc = _load_true(scanner)
    if not _is_loc_ok(true_loc):
        raise ValueError("missing initial true location")

    ok, reason = _is_anchor_fresh(scanner)
    if not ok:
        raise ValueError(f"initial true location not usable: {reason}")

    planned = {
        "location_ok": True,
        "x_m": float(true_loc["x_m"]),
        "y_m": float(true_loc["y_m"]),
        "heading_deg": utility._deg_norm_360(float(true_loc["heading_deg"])),
    }

    _save_planned(scanner, planned)
    return planned


# ===== s1waiting_report =====

def s1waiting_report(scanner: str) -> Dict[str, Any]:
    return {
        "status": "waiting",
        "state": S1_WAITING_REPORT,
        "detail": "waiting for expected mobility report",
    }

@preparation_guarded
def process_s1_event(scanner: str, source: str, timer_token: Optional[str] = None) -> Dict[str, Any]:
    """
    Unified S1 event resolver.

    source:
      - "report"  : triggered by robot API report arrival
      - "timeout" : triggered by S1 timer callback
    """
    owner = _acquire_s1_lock(scanner)
    if not owner:
        return {
            "status": "blocked",
            "scanner": scanner,
            "detail": "s1 event lock busy",
        }

    try:
        state = _get_state(scanner)
        if state != S1_WAITING_REPORT:
            return {
                "status": "blocked",
                "scanner": scanner,
                "state": state,
                "detail": f"s1 event ignored in {state}",
            }

        # ---------------------------------------------------------
        # Source A: report arrival
        # ---------------------------------------------------------
        if source == "report":
            if config.r.hget(key_time(scanner), "communication_deadline") and (
                    link.disposition(scanner, key_time(scanner), "communication_deadline") == "expired"):
                _cancel_s1_timer(scanner)
                _set_state(scanner, S7_STOPPED, "communication_timeout: late report")
                return s7stopped(scanner)
            ok, reason = _s1_has_fresh_report(scanner)
            if not ok:
                return {
                    "status": "waiting",
                    "scanner": scanner,
                    "state": S1_WAITING_REPORT,
                    "detail": reason,
                }

            match_ok, match_reason = _s1_report_matches_expected_command(scanner)
            if not match_ok:
                return {
                    "status": "waiting",
                    "scanner": scanner,
                    "state": S1_WAITING_REPORT,
                    "detail": match_reason,
                }

            _cancel_s1_timer(scanner)
            return enter_s1waiting_report_on_report(scanner)

        # ---------------------------------------------------------
        # Source B: timeout callback
        # ---------------------------------------------------------
        if source == "timeout":
            current_token = utility._hget(key_time(scanner), "s1_timer_token", "")
            if not current_token or str(current_token) != str(timer_token or ""):
                return {
                    "status": "ignored",
                    "scanner": scanner,
                    "detail": "stale s1 timeout token",
                }

            # If a valid report is already present, let normal path win.
            ok, _ = _s1_has_fresh_report(scanner)
            if ok:
                match_ok, _ = _s1_report_matches_expected_command(scanner)
                if match_ok:
                    _cancel_s1_timer(scanner)
                    return enter_s1waiting_report_on_report(scanner)

            # A site crossing deliberately requires a fresh report at every
            # precondition/crossing/correction boundary.  Ordinary location
            # propagation or retry recovery is unsafe here.
            if _site_macro_active(scanner):
                _cancel_s1_timer(scanner)
                detail = f"site macro report timeout after {S1_REPORT_TIMEOUT_SEC}s"
                result = _s5_stop_experiment(
                    scanner,
                    detail=detail,
                    error={
                        "site_macro_context": _load_site_macro_context(scanner),
                        "timeout_source": source,
                    },
                )
                _set_state(scanner, S7_STOPPED, detail)
                return result

            gate = link.disposition(scanner, key_time(scanner), "communication_deadline")
            if gate == "wait":
                _start_s1_timer(scanner, delay=2)
                return {"status": "waiting", "scanner": scanner, "state": S1_WAITING_REPORT,
                        "detail": "waiting for robot poll; retry not spent"}
            if gate == "expired":
                _cancel_s1_timer(scanner)
                _set_state(scanner, S7_STOPPED, "communication_timeout waiting for mobility report")
                return s7stopped(scanner)

            if (_last_issued_source(scanner) in (_GEOMETRY_RETRY, *move2scan.CHECKS)
                    or move2scan.current(scanner).get("recovery")):
                _cancel_s1_timer(scanner)
                _set_state(scanner, S7_STOPPED, "stationary or recovery command timed out")
                return s7stopped(scanner)

            # No acceptable report has arrived in time -> dangerous.
            state_hash = key_state(scanner)
            old_busy_count = int(utility._hget(state_hash, "busy_count", "0") or "0")
            new_busy_count = old_busy_count + 1

            utility._hset_many(
                state_hash,
                {
                    "busy_count": str(new_busy_count),
                    "need_location_recovery": "true",
                    "location_recovery_context": "accident",
                    "location_recovery_phase": "need_report_location",
                    "robot_safety_state": "WAITING_LOCATION_RETRY",
                    "need_location_retry": "false",
                    "state_detail": f"s1 timeout after {_report_timeout(scanner)}s",
                    "state_updated_at": utility.local_ts(),
                },
            )

            _cancel_s1_timer(scanner)

            # Missing reports must obey the same cumulative limit as abnormal
            # reports; otherwise each recovery report can time out forever.
            unexpected_sum = _unexpected_event_sum(
                busy_count=new_busy_count,
                collision_veto_count=int(utility._hget(state_hash, "collision_veto_count", "0") or "0"),
                exec_fail_count=int(utility._hget(state_hash, "exec_fail_count", "0") or "0"),
            )
            if unexpected_sum >= UNEXPECTED_EVENT_SUM_LIMIT:
                detail = (
                    f"s1 report timeout after {S1_REPORT_TIMEOUT_SEC}s; "
                    f"UNEXPECTED_EVENT_SUM_LIMIT sum={unexpected_sum} "
                    f"limit={UNEXPECTED_EVENT_SUM_LIMIT}"
                )
                _set_state(scanner, S7_STOPPED, detail)
                return run_state_machine(scanner)

            _set_state(scanner, S4_WAITING_LOCATION_RETRY, f"s1 timeout after {_report_timeout(scanner)}s")
            return run_state_machine(scanner)

        return {
            "status": "error",
            "scanner": scanner,
            "detail": f"unknown s1 event source: {source}",
        }

    finally:
        _release_s1_lock(scanner, owner)

def enter_s1waiting_report_on_report(scanner: str) -> Dict[str, Any]:
    """
    Handle mobility report in S1.

    Responsibilities:
    - validate report matches expected command
    - reject irrelevant or outdated reports
    - cancel S1 timer on valid report
    - transition to S2

    Note:
    - timeout path is handled separately by timer callback
    """
    report = _load_report_json(scanner)
    if not isinstance(report, dict) or not report:
        _set_state(scanner, S7_STOPPED, "missing mobility report at s1 entry")
        return s7stopped(scanner)

    try:
        from tools.movement_evidence import preserve
        binding = utility._hget_json(key_state(scanner), "movement_binding_json")
        preserve(config, scanner, binding, report)
    except Exception:
        import logging
        logging.exception("Cannot preserve movement evidence for %s", scanner)

    # S1 already matched this report to the issued action, arguments,
    # attempt and time. A camera retry cannot establish a motor stop.
    # Only an explicit Boolean from the motor driver authorizes isolation.
    confirmed = report.get("motor_stop_confirmed") is True
    if report.get("last_command") != "mobility.report.location" or _short_report(report):
        config.r.hset(key_time(scanner), "matched_terminal_report", "1" if confirmed else "0")
    elif report.get("motor_stop_confirmed") is False:
        # A contradictory report (e.g. a busy robot) revokes old evidence.
        config.r.hset(key_time(scanner), "matched_terminal_report", "0")
    _set_state(scanner, S2_EVALUATING_POLICY, "fresh report received")
    return run_state_machine(scanner)

def _s1_has_fresh_report(scanner: str) -> tuple[bool, str]:
    report_ts = utility._hget(key_time(scanner), "last_mobility_report_at", "")
    issued_ts = utility._hget(key_time(scanner), "last_planned_command_issued_at", "")

    if not issued_ts:
        return False, "missing last_planned_command_issued_at"

    if not report_ts:
        return False, "missing last_mobility_report_at"

    if report_ts < issued_ts:
        return False, "report not fresh yet"

    return True, ""

def _report_timeout(scanner):
    # The inline runner has a 45 s hard deadline. This is not a dwell delay.
    return S1_REPORT_TIMEOUT_SEC + (45 if move2scan.current(scanner).get("capture") else 0)


def _s1_has_timed_out(scanner: str) -> tuple[bool, str]:
    issued_ts = utility._hget(key_time(scanner), "last_planned_command_issued_at", "")
    if not issued_ts:
        return False, "missing last_planned_command_issued_at"

    try:
        issued_dt = utility.parse_local_dt(issued_ts)
        now_dt = utility.parse_local_dt(utility.local_ts())
    except Exception:
        return False, "time parse failed"

    elapsed = (now_dt - issued_dt).total_seconds()
    if elapsed >= _report_timeout(scanner):
        return True, f"s1 report timeout after {int(elapsed)} sec"

    return False, ""

def _s1_report_matches_expected_command(scanner: str) -> tuple[bool, str]:
    report = _load_report_json(scanner)
    if not isinstance(report, dict) or not report:
        return False, "missing mobility report json"

    expected_action = utility._hget(key_pose(scanner), "last_planned_command_action", "")
    expected_args_raw =  utility._hget(key_pose(scanner), "last_planned_command_args_json", "")

    report_action = str(report.get("last_command") or "").strip()
    report_args = report.get("last_command_args") or {}

    try:
        expected_args = json.loads(expected_args_raw) if str(expected_args_raw).strip() else {}
        if not isinstance(expected_args, dict):
            return False, "expected command args is not a JSON object"
    except Exception as e:
        return False, f"expected command args decode failed: {e}"

    if not isinstance(report_args, dict):
        return False, "report command args is not a JSON object"

    if report_args.get("_m2s_token") != move2scan.current(scanner).get("token"):
        return False, "move2scan attempt mismatch"
    if "_m2s_token" in report_args:
        report_args = {k: v for k, v in report_args.items() if k not in ("_m2s_token", "_m2s_capture")}
    if _last_issued_source(scanner) in (_GEOMETRY_RETRY, *move2scan.CHECKS):
        # Compare timestamps from the same robot clock, even outside move2scan.
        try:
            previous = float(utility._hget(key_state(scanner), "geometry_previous_finished_ts", "0"))
            finished = float(report.get("last_command_finished_ts") or 0)
            if not math.isfinite(finished) or not finished > previous:
                return False, "old stationary location report"
        except (TypeError, ValueError):
            return False, "invalid stationary location report timestamp"
    if not expected_action:
        return False, "missing expected action"
    if report_action != expected_action:
        return False, f"report action mismatch: expected {expected_action}, got {report_action}"

    try:
        expected_action_n, expected_args_n = _normalize_mobility_command(expected_action, expected_args)
        report_action_n, report_args_n = _normalize_mobility_command(report_action, report_args)
    except Exception as e:
        return False, f"command normalization failed: {e}"

    if expected_action_n != report_action_n:
        return False, f"normalized action mismatch: expected {expected_action_n}, got {report_action_n}"

    if expected_args_n != report_args_n:
        return False, "normalized command args mismatch"

    preparation_scope = utility._hget(key_state(scanner), "preparation_scope", "")
    if preparation_scope:
        # Preparation must not accept a robot's repeatedly polled old report.
        # This extra freshness gate is inactive in ordinary experiments.
        from tools.preparation.nms_preparation_positioning import preparation_report_fresh
        evidence = utility._hget_json(key_pose(scanner), "preparation_evidence_json")
        baseline = utility._hget_json(key_state(scanner), "preparation_baseline_report_json")
        return preparation_report_fresh(
            report,
            utility._hget(key_time(scanner), "last_planned_command_issued_at", ""),
            (evidence.get("report") if evidence.get("scope") == preparation_scope else baseline) or {},
        )

    return True, ""

def _s1_lock_key(scanner: str) -> str:
    return f"{config.KEY_PREFIX}scanner:{scanner}:mobility:s1_event_lock"

def _acquire_s1_lock(scanner: str) -> str:
    owner = uuid.uuid4().hex
    ok = config.r.set(_s1_lock_key(scanner), owner, nx=True, ex=S1_EVENT_LOCK_TTL_SEC)
    return owner if ok else ""

def _release_s1_lock(scanner: str, owner: str) -> None:
    key = _s1_lock_key(scanner)
    try:
        cur = config.r.get(key) or ""
        if isinstance(cur, bytes):
            cur = cur.decode("utf-8", errors="ignore")
        if str(cur) == str(owner):
            config.r.delete(key)
    except Exception:
        pass

def _start_s1_timer(scanner: str, delay=None) -> None:
    if delay is None:
        delay = _report_timeout(scanner)
    _cancel_s1_timer(scanner)

    token = uuid.uuid4().hex
    utility._hset_many(
        key_time(scanner),
        {
            "s1_timer_token": token,
            "s1_timer_started_at": utility.local_ts(),
        },
    )

    t = threading.Timer(delay, _s1_timeout_callback, args=(scanner, token))
    t.daemon = True
    _S1_TIMERS[scanner] = t
    t.start()

def _cancel_s1_timer(scanner: str) -> None:
    t = _S1_TIMERS.pop(scanner, None)
    if t is not None:
        try:
            t.cancel()
        except Exception:
            pass

    utility._hset_many(
        key_time(scanner),
        {
            "s1_timer_token": "",
            "s1_timer_started_at": "",
        },
    )

def _s1_timeout_callback(scanner: str, token: str) -> None:
    process_s1_event(scanner, source="timeout", timer_token=token)


# ===== s2evaluating_policy =====

def s2evaluating_policy(scanner: str) -> Dict[str, Any]:
    entry_reason = _get_s2_entry_reason(scanner)

    # ---------------------------------------------------------
    # Special entry: busy retry timer fired
    # ---------------------------------------------------------
    if entry_reason == "busy_retry_timer":
        _clear_s2_entry_reason(scanner)

        last_action = utility._hget(key_pose(scanner), "last_planned_command_action", "")
        last_args_raw = utility._hget(key_pose(scanner), "last_planned_command_args_json", "")

        if not last_action or not last_args_raw:
            _cancel_busy_retry_timer(scanner)
            _set_state(scanner, S7_STOPPED, "MOBILITY_BUSY retry missing previous command")
            return s7stopped(scanner)

        try:
            last_args = json.loads(last_args_raw) if isinstance(last_args_raw, str) else last_args_raw
        except Exception as e:
            _cancel_busy_retry_timer(scanner)
            _set_state(
                scanner,
                S7_STOPPED,
                f"MOBILITY_BUSY retry bad previous args json: {type(e).__name__}: {e}",
            )
            return s7stopped(scanner)

        if not isinstance(last_args, dict):
            _cancel_busy_retry_timer(scanner)
            _set_state(
                scanner,
                S7_STOPPED,
                f"MOBILITY_BUSY retry previous args not dict: {type(last_args).__name__}",
            )
            return s7stopped(scanner)

        try:
            last_action, last_args = _normalize_mobility_command(last_action, last_args)
        except Exception as e:
            _cancel_busy_retry_timer(scanner)
            _set_state(
                scanner,
                S7_STOPPED,
                f"MOBILITY_BUSY retry bad previous command: {type(e).__name__}: {e}",
            )
            return s7stopped(scanner)

        _save_outgoing_command_preview(
            scanner,
            action=last_action,
            args=last_args,
            source="retry_busy",
        )

        append_trace_event(
            event="command_reissued",
            scanner=scanner,
            trace_id=_trace_active_id(scanner),
            data={
                "source": "retry_busy",
                "action": last_action,
                "args": last_args,
            },
        )

        _save_last_issued_command(
            scanner,
            action=last_action,
            args=last_args,
        )

        _cancel_busy_retry_timer(scanner)
        _set_state(scanner, S1_WAITING_REPORT, "busy retry command reissued")
        _start_s1_timer(scanner)

        return {
            "state": S1_WAITING_REPORT,
            "status": "retry",
            "detail": "busy retry command reissued",
        }

    # ---------------------------------------------------------
    # Normal entry: evaluate latest report policy
    # ---------------------------------------------------------
    guarded = _guarded_report(scanner, _load_report_json(scanner))
    if guarded is not None:
        return guarded
    result = _s2_evaluate_policy(scanner)

    transition_to = result["transition_to"]
    _set_state(scanner, transition_to, result["detail"])

    if transition_to in (S0_IDLE, S1_WAITING_REPORT, S2_EVALUATING_POLICY):
        return {
            "state": transition_to,
            "status": result["status"],
            "detail": result["detail"],
        }

    return run_state_machine(scanner)

def _guard_stop(scanner, reason):
    _set_state(scanner, S7_STOPPED, reason)
    return s7stopped(scanner)


def _short_report(report):
    return (report.get("last_command") in ("mobility.turn_move_turn.forward", "mobility.report.location")
            and (report.get("motion_io") or {}).get("stationary_short_move") is True)


def _reliable_pose(loc):
    return bool(loc and loc.get("location_ok") is True
                and str(loc.get("source", "")).startswith("apriltag")
                and (loc.get("confidence") or {}).get("level") == "HIGH"
                and all(type(loc.get(k)) in (float, int) and math.isfinite(loc[k])
                        for k in ("x_m", "y_m", "heading_deg")))


def _yaw_residual_ok(scanner, loc):
    target = _load_planned(scanner)
    if not _is_loc_ok(target):
        return False
    limit = min(.40, float(getattr(config, "MOBILITY_FIRST_CORRECTION_MAX_M", .30)))
    return math.hypot(loc["x_m"] - target["x_m"], loc["y_m"] - target["y_m"]) <= limit


def _guard_issue(scanner, report, source, angle=None):
    action = "mobility.report.location" if angle is None else "mobility.turn"
    args = {} if angle is None else {"angle_deg": angle}
    utility._hset_many(key_state(scanner), {
        "geometry_previous_finished_ts": str(report["last_command_finished_ts"]),
    })
    _save_last_issued_command(scanner, action=action, args=args)
    _save_outgoing_command_preview(scanner, action=action, args=args, source=source)
    _set_state(scanner, S1_WAITING_REPORT, source)
    _start_s1_timer(scanner)
    append_trace_event(event="mobility_guard_recovery", scanner=scanner,
                       trace_id=_trace_active_id(scanner),
                       data={"source": source, "action": action, "args": args})
    return dict(status="retry", state=S1_WAITING_REPORT, detail=source)


def _short_failure(scanner, report, source, ctx, reason):
    # Only a no-drive capture can authorize a camera retry and then a turn.
    # No fallback to a propagated pose or to an accident retry.
    if (report.get("motor_stop_confirmed") is not True or not ctx
            or _get_correction_counter(scanner) != 0
            or not move2scan.active_scope(scanner, ctx)):
        return _guard_stop(scanner, "recovery unavailable: " + reason)
    if _short_report(report) and not ctx.get("recovery"):
        return _guard_issue(scanner, report, move2scan.SHORT_CHECK)
    if source == move2scan.SHORT_CHECK and ctx.get("recovery") == source:
        # Neither the skipped move nor the retry drove the wheels. Only use
        # the preceding measured pose to plan rotation, never to accept RSSI.
        pose = _load_true(scanner)
        if _reliable_pose(pose):
            x, y = pose["x_m"], pose["y_m"]
            preferred = lookup_preferred_direction(x_m=x, y_m=y)
            if preferred.get("ok"):
                angle = (float(preferred["preferred_heading_deg"]) - pose["heading_deg"] + 180) % 360 - 180
                # Avoid the two-leg workaround for tiny heading changes.
                from tools.preparation.route_truncation import path_conflict
                if (30 <= abs(angle) <= 180
                        and _is_path_clear_debug(x, y, x, y, exclude_scanner=scanner)[0]
                        and not path_conflict(scanner, (x, y), (x, y))):
                    return _guard_issue(scanner, report, move2scan.VISIBILITY, angle)
    return _guard_stop(scanner, "stationary recovery exhausted: " + reason)


def _guarded_report(scanner, report):
    source = _last_issued_source(scanner)
    ctx = move2scan.current(scanner)
    code = report.get("last_error_code")
    diag = report.get("motion_io") or {}
    yaw = diag.get("forward_yaw") or {}
    tripped = code == "FORWARD_YAW_EXCEEDED" or yaw.get("aborted") is True
    if not (tripped or _short_report(report) or source in move2scan.CHECKS or ctx.get("recovery")):
        return None
    args = report.get("last_command_args") or {}
    if (report.get("motor_stop_confirmed") is not True or not ctx
            or not ctx.get("token") or args.get("_m2s_token") != ctx["token"]
            or not move2scan.active_scope(scanner, ctx) or _site_macro_active(scanner)):
        return _guard_stop(scanner, "motion guard: stop or registration not verified")
    if tripped:
        stops = diag.get("motor_stops") or []
        if (code != "FORWARD_YAW_EXCEEDED" or yaw.get("aborted") is not True
                or report.get("last_exec_status") != "error"
                or type(yaw.get("signed_deg")) not in (float, int)
                or not math.isfinite(yaw["signed_deg"]) or abs(yaw["signed_deg"]) < 25
                or report.get("last_command") != "mobility.turn_move_turn.forward"
                or args.get("move_profile", "default") != "default"
                or diag.get("gyro_integration_valid") is not True or diag.get("faults")
                or not stops or stops[-1].get("ok") is not True
                or not 0 <= stops[-1].get("elapsed_ms", 999) <= 60
                or _get_correction_counter(scanner) != 0 or ctx.get("recovery")):
            return _guard_stop(scanner, "forward yaw: unsafe or already correcting")
        if not move2scan.claim_yaw(scanner, ctx):
            return _guard_stop(scanner, "repeated excessive forward yaw")
        return _guard_issue(scanner, report, move2scan.YAW_CHECK)
    if source in move2scan.CHECKS and ctx.get("recovery") != source:
        return _guard_stop(scanner, "recovery context mismatch")
    if code in ("NO_TAG_VISIBLE", "LOCATION_CAPTURE_FAIL"):
        return _short_failure(scanner, report, source, ctx, code)
    if code or report.get("last_exec_status") not in ("completed", "ok"):
        return _guard_stop(scanner, "motion guard failure: " + str(code))
    if not _latest_report_location_result_ok(scanner):
        return _short_failure(scanner, report, source, ctx, "no valid camera result")
    return None


def _s2_evaluate_policy(scanner: str) -> Dict[str, Any]:
    report = _load_report_json(scanner)

    last_exec_status = str(report.get("last_exec_status") or "").strip()
    last_error_code = str(report.get("last_error_code") or "").strip()
    last_error_detail = str(report.get("last_error_detail") or "").strip()

    state_hash = key_state(scanner)
    old_collision_veto_count = int(utility._hget(state_hash, "collision_veto_count", "0") or "0")
    old_busy_count = int(utility._hget(state_hash, "busy_count", "0") or "0")
    old_exec_fail_count = int(utility._hget(state_hash, "exec_fail_count", "0") or "0")
    old_visibility_turn_count = int(utility._hget(state_hash, "visibility_turn_count", "0") or "0")
    old_context = str(utility._hget(state_hash, "location_recovery_context", "") or "")
    old_phase = str(utility._hget(state_hash, "location_recovery_phase", "") or "")
    issued_source = _last_issued_source(scanner)

    out = {
        "last_error_code": last_error_code,
        "last_error_detail": last_error_detail[:300],
        "need_location_recovery": "false",
        "need_location_retry": "false",      # legacy cleared field
        "retry_count": "0",                  # legacy cleared field
        "stop_experiment": "false",
        "stop_reason": "",
        "robot_safety_state": "NORMAL",
        "visibility_turn_count": str(old_visibility_turn_count),
        "location_recovery_context": old_context,
        "location_recovery_phase": old_phase,
        "collision_veto_count": str(old_collision_veto_count),
        "busy_count": str(old_busy_count),
        "exec_fail_count": str(old_exec_fail_count),
    }

    if issued_source == _GEOMETRY_RETRY and (
        last_error_code or last_exec_status.lower() not in ("completed", "ok")
        or not _latest_report_location_result_ok(scanner)
        or (utility._hget(state_hash, "geometry_stop_required", "0") == "1"
            and report.get("motor_stop_confirmed") is not True)
    ):
        return dict(status="stop", transition_to=S7_STOPPED,
                    detail="stationary localization failed: " + (last_error_code or last_exec_status))

    # Macro staging/crossing/landing is strict: no busy retry, dead-spot turn,
    # accident recovery, or pose propagation may substitute for a clean report.
    if _site_macro_active(scanner) and (
        last_error_code
        or last_exec_status.lower() not in ("completed", "accepted", "ok", "")
    ):
        out.update({
            "need_location_recovery": "false",
            "stop_experiment": "true",
            "stop_reason": f"SITE_MACRO_REPORT_FAILURE:{last_error_code or last_exec_status}",
            "robot_safety_state": "UNSAFE_STOP",
        })
        utility._hset_many(state_hash, out)
        _save_policy_time(scanner)
        return {
            "status": "stop",
            "transition_to": S7_STOPPED,
            "detail": f"site macro report failure: {last_error_code or last_exec_status}",
        }

    def recovery_exhausted_detail(code: str) -> Dict[str, Any]:
        out.update({
            "need_location_recovery": "false",
            "stop_experiment": "true",
            "stop_reason": "LOCATION_RECOVERY_EXHAUSTED",
            "robot_safety_state": "UNSAFE_STOP",
            "location_recovery_phase": "failed",
        })
        utility._hset_many(state_hash, out)
        _save_policy_time(scanner)
        return {
            "status": "stop",
            "transition_to": S7_STOPPED,
            "detail": f"{code}: location recovery exhausted after visibility_turn_count={old_visibility_turn_count}",
        }

    def mark_deadspot(code: str) -> Dict[str, Any]:
        # A no-tag/location failure after a normal mobility command should not
        # repeat report.location from the same heading.  S4 will issue exactly
        # one +90-degree visibility turn if still available.
        if issued_source == "location_recovery_visibility_turn" or old_phase == "after_visibility_turn" or old_visibility_turn_count >= VISIBILITY_TURN_LIMIT:
            return recovery_exhausted_detail(code)

        out.update({
            "need_location_recovery": "true",
            "location_recovery_context": "deadspot",
            "location_recovery_phase": "need_visibility_turn",
            "robot_safety_state": "LOCATION_RECOVERY_NEEDED",
        })
        utility._hset_many(state_hash, out)
        _save_policy_time(scanner)
        return {
            "status": "retry",
            "transition_to": S4_WAITING_LOCATION_RETRY,
            "detail": f"{code}: deadspot recovery needs visibility turn",
        }

    def mark_accident(code: str, *, collision_veto_count: int, exec_fail_count: int, busy_count: int) -> Dict[str, Any]:
        unexpected_sum = _unexpected_event_sum(
            busy_count=busy_count,
            collision_veto_count=collision_veto_count,
            exec_fail_count=exec_fail_count,
        )
        if unexpected_sum >= UNEXPECTED_EVENT_SUM_LIMIT:
            out.update({
                "busy_count": str(busy_count),
                "collision_veto_count": str(collision_veto_count),
                "exec_fail_count": str(exec_fail_count),
                "need_location_recovery": "false",
                "stop_experiment": "true",
                "stop_reason": "UNEXPECTED_EVENT_SUM_LIMIT",
                "robot_safety_state": "UNSAFE_STOP",
            })
            utility._hset_many(state_hash, out)
            _save_policy_time(scanner)
            return {
                "status": "stop",
                "transition_to": S7_STOPPED,
                "detail": f"{code} sum={unexpected_sum}",
            }

        out.update({
            "busy_count": str(busy_count),
            "collision_veto_count": str(collision_veto_count),
            "exec_fail_count": str(exec_fail_count),
            "need_location_recovery": "true",
            "location_recovery_context": "accident",
            "location_recovery_phase": "need_report_location",
            "stop_experiment": "false",
            "stop_reason": "",
            "robot_safety_state": "LOCATION_RECOVERY_NEEDED",
        })
        utility._hset_many(state_hash, out)
        _save_policy_time(scanner)
        return {
            "status": "retry",
            "transition_to": S4_WAITING_LOCATION_RETRY,
            "detail": f"{code} sum={unexpected_sum}; accident recovery needs report.location",
        }

    # Healthy path.
    # Do not reset abnormal counters merely because a recovery report/turn is healthy;
    # otherwise one accident followed by a successful diagnostic report would erase
    # the safety history for the same transaction.
    if not last_error_code and last_exec_status.lower() in ("completed", "accepted", "ok", ""):
        if _is_location_recovery_source(issued_source):
            out.update({
                "need_location_recovery": "false",
                "stop_experiment": "false",
                "stop_reason": "",
                "robot_safety_state": "NORMAL",
                "busy_count": str(old_busy_count),
                "collision_veto_count": str(old_collision_veto_count),
                "exec_fail_count": str(old_exec_fail_count),
            })
        else:
            out.update({
                "need_location_recovery": "false",
                "stop_experiment": "false",
                "stop_reason": "",
                "robot_safety_state": "NORMAL",
                "visibility_turn_count": "0",
                "location_recovery_context": "",
                "location_recovery_phase": "",
                "collision_veto_count": "0",
                "busy_count": "0",
                "exec_fail_count": "0",
            })
        utility._hset_many(state_hash, out)
        _save_policy_time(scanner)
        return {
            "status": "ok",
            "transition_to": S3_SOLVING_TRUE_LOCATION,
            "detail": "healthy mobility report",
        }

    # No-tag-visible path.
    # New policy: do not treat this as normal sparse-tag propagation.
    # It is a location failure that triggers the +90-degree visibility-turn path.
    if last_error_code in NO_TAG_OK_CODES:
        return mark_deadspot(last_error_code)

    # Immediate stop
    if last_error_code in IMMEDIATE_STOP_ERROR_CODES:
        out.update({
            "need_location_recovery": "false",
            "stop_experiment": "true",
            "stop_reason": last_error_code,
            "robot_safety_state": "UNSAFE_STOP",
        })
        utility._hset_many(state_hash, out)
        _save_policy_time(scanner)
        return {
            "status": "stop",
            "transition_to": S7_STOPPED,
            "detail": f"immediate stop due to {last_error_code}",
        }

    # Busy
    if last_error_code == "MOBILITY_BUSY":
        busy_count = old_busy_count + 1
        unexpected_sum = _unexpected_event_sum(
            busy_count=busy_count,
            collision_veto_count=old_collision_veto_count,
            exec_fail_count=old_exec_fail_count,
        )

        if unexpected_sum >= UNEXPECTED_EVENT_SUM_LIMIT:
            out.update({
                "busy_count": str(busy_count),
                "need_location_recovery": "false",
                "stop_experiment": "true",
                "stop_reason": "UNEXPECTED_EVENT_SUM_LIMIT",
                "robot_safety_state": "UNSAFE_STOP",
            })
            utility._hset_many(state_hash, out)
            _save_policy_time(scanner)
            _cancel_busy_retry_timer(scanner)
            _clear_s2_entry_reason(scanner)
            return {
                "status": "stop",
                "transition_to": S7_STOPPED,
                "detail": f"MOBILITY_BUSY sum={unexpected_sum}",
            }

        out.update({
            "busy_count": str(busy_count),
            "need_location_recovery": "false",
            "stop_experiment": "false",
            "stop_reason": "",
            "robot_safety_state": "WAITING_PREVIOUS_MOTION",
        })
        utility._hset_many(state_hash, out)
        _save_policy_time(scanner)

        _set_s2_entry_reason(scanner, "busy_retry_timer")
        _start_busy_retry_timer(scanner)

        return {
            "status": "wait",
            "transition_to": S2_EVALUATING_POLICY,
            "detail": f"MOBILITY_BUSY sum={unexpected_sum}; busy retry timer started",
        }

    # Collision vetoes
    if last_error_code in COLLISION_ERROR_CODES:
        return mark_accident(
            last_error_code,
            collision_veto_count=old_collision_veto_count + 1,
            exec_fail_count=old_exec_fail_count,
            busy_count=old_busy_count,
        )

    # Recoverable failures
    if last_error_code in RECOVERABLE_ERROR_CODES:
        if last_error_code == "LOCATION_CAPTURE_FAIL":
            # If report.location or a visibility turn was already part of recovery,
            # then LOCATION_CAPTURE_FAIL means that recovery step failed.  S4 will
            # either advance to the visibility turn or stop if the turn was already used.
            if issued_source == "location_recovery_report":
                out.update({
                    "need_location_recovery": "true",
                    "location_recovery_context": old_context or "accident",
                    "location_recovery_phase": "need_visibility_turn",
                    "robot_safety_state": "LOCATION_RECOVERY_NEEDED",
                })
                utility._hset_many(state_hash, out)
                _save_policy_time(scanner)
                return {
                    "status": "retry",
                    "transition_to": S4_WAITING_LOCATION_RETRY,
                    "detail": "LOCATION_CAPTURE_FAIL after recovery report; needs visibility turn",
                }

            return mark_deadspot(last_error_code)

        # MOVE_EXEC_FAIL / TURN_EXEC_FAIL are abnormal motion-integrity failures.
        exec_fail_count = old_exec_fail_count + 1
        return mark_accident(
            last_error_code,
            collision_veto_count=old_collision_veto_count,
            exec_fail_count=exec_fail_count,
            busy_count=old_busy_count,
        )

    # Unknown error code -> conservative stop
    if last_error_code:
        out.update({
            "need_location_recovery": "false",
            "stop_experiment": "true",
            "stop_reason": f"UNKNOWN_ERROR_CODE:{last_error_code}",
            "robot_safety_state": "UNSAFE_STOP",
        })
        utility._hset_many(state_hash, out)
        _save_policy_time(scanner)
        return {
            "status": "stop",
            "transition_to": S7_STOPPED,
            "detail": f"unknown error code {last_error_code}",
        }

    # Strange status but no error code -> accident-style diagnostic recovery.
    return mark_accident(
        f"unexpected status '{last_exec_status}'",
        collision_veto_count=old_collision_veto_count,
        exec_fail_count=old_exec_fail_count,
        busy_count=old_busy_count + 1,
    )

def _unexpected_event_sum(
    busy_count: int,
    collision_veto_count: int,
    exec_fail_count: int,
) -> int:
    return int(busy_count) + int(collision_veto_count) + int(exec_fail_count)

def _start_busy_retry_timer(scanner: str) -> None:
    _cancel_busy_retry_timer(scanner)

    token = uuid.uuid4().hex
    utility._hset_many(
        key_time(scanner),
        {
            "busy_retry_token": token,
            "busy_retry_started_at": utility.local_ts(),
        },
    )

    t = threading.Timer(MOBILITY_BUSY_RETRY_WAIT_SEC, _busy_retry_timeout_callback, args=(scanner, token))
    t.daemon = True
    _BUSY_RETRY_TIMERS[scanner] = t
    t.start()

def _cancel_busy_retry_timer(scanner: str) -> None:
    t = _BUSY_RETRY_TIMERS.pop(scanner, None)
    if t is not None:
        try:
            t.cancel()
        except Exception:
            pass

    utility._hset_many(
        key_time(scanner),
        {
            "busy_retry_token": "",
            "busy_retry_started_at": "",
        },
    )

def _cancel_runtime_timers(scanner: str) -> None:
    """Cancel all active in-process mobility timers for one scanner."""
    _cancel_s1_timer(scanner)
    _cancel_busy_retry_timer(scanner)


@preparation_guarded
def _busy_retry_timeout_callback(scanner: str, token: str) -> None:
    """
    Busy-retry timer callback.

    Important:
        Do NOT clear s2_entry_reason here.

    Reason:
        s2evaluating_policy() uses s2_entry_reason == "busy_retry_timer"
        to enter the special retry path that reissues the previous command.

        If this callback clears s2_entry_reason before run_state_machine(),
        S2 will wrongly re-evaluate the same stored MOBILITY_BUSY report,
        increment busy_count again, and may stop at sum=2.

    Ownership checks are done here.
    Cleanup is done inside s2evaluating_policy() after it consumes the marker.
    """
    current_state = _get_state(scanner)
    current_token = utility._hget(key_time(scanner), "busy_retry_token", "")
    entry_reason = _get_s2_entry_reason(scanner)

    # Validate ownership.
    if current_state != S2_EVALUATING_POLICY:
        return

    if str(current_token or "") != str(token):
        return

    if entry_reason != "busy_retry_timer":
        return

    # Let s2evaluating_policy() consume the busy_retry_timer marker.
    # It will:
    #   - clear s2_entry_reason
    #   - reissue the previous command
    #   - cancel busy retry timer
    #   - enter S1
    run_state_machine(scanner)

def _set_s2_entry_reason(scanner: str, reason: str) -> None:
    utility._hset_many(
        key_state(scanner),
        {
            "s2_entry_reason": str(reason or ""),
        },
    )

def _get_s2_entry_reason(scanner: str) -> str:
    return str(utility._hget(key_state(scanner), "s2_entry_reason", "") or "").strip()

def _clear_s2_entry_reason(scanner: str) -> None:
    utility._hset_many(
        key_state(scanner),
        {
            "s2_entry_reason": "",
        },
    )


def _last_issued_action(scanner: str) -> str:
    return str(utility._hget(key_pose(scanner), "last_planned_command_action", "") or "").strip()


def _last_issued_source(scanner: str) -> str:
    return str(utility._hget(key_state(scanner), "outgoing_command_source", "") or "").strip()


def _is_location_precondition_source(source: str) -> bool:
    return source in (
        "location_precondition",
        "location_precondition_visibility_turn",
    )


def _is_location_recovery_source(source: str) -> bool:
    return source in (
        _GEOMETRY_RETRY,
        "location_recovery_report",
        "location_recovery_visibility_turn",
    )


def _clear_location_recovery_fields(scanner: str) -> None:
    utility._hset_many(
        key_state(scanner),
        {
            "need_location_recovery": "false",
            "location_recovery_context": "",
            "location_recovery_phase": "",
            "visibility_turn_count": "0",
            "last_visibility_turn_angle_deg": "",
            "last_location_recovery_action": "",
            "last_location_recovery_args_json": "",
            # Legacy fields retained only as cleared values during migration.
            "need_location_retry": "false",
            "retry_count": "0",
        },
    )


def _set_location_recovery_needed(
    scanner: str,
    *,
    context: str,
    phase: str,
    detail: str = "",
) -> None:
    utility._hset_many(
        key_state(scanner),
        {
            "need_location_recovery": "true",
            "location_recovery_context": str(context or ""),
            "location_recovery_phase": str(phase or ""),
            "robot_safety_state": "LOCATION_RECOVERY_NEEDED",
            "last_location_recovery_detail": str(detail or "")[:300],
            # Legacy fields retained only as cleared values during migration.
            "need_location_retry": "false",
        },
    )


def _latest_report_location_result_ok(scanner: str) -> bool:
    report = _load_report_json(scanner)
    loc = report.get("last_location_result") if isinstance(report, dict) else {}
    return isinstance(loc, dict) and bool(loc.get("ok"))



# ---------------------------------------------------------------------------
# Passive S3 robot-location helper I/O dump
#
# Purpose:
#   Capture the exact boundary around the part of S3 that will later be
#   replaced by the new robot-location helper.
#
# Chosen boundary:
#   S3 keeps report loading + AprilTag extraction.
#   New helper will receive normalized visible-tag observations,
#   load the tag map internally, and solve the robot pose.
#
# Safety:
#   Dump failures are swallowed deliberately.  Debug I/O must never alter
#   state-machine behavior or state transitions.
# ---------------------------------------------------------------------------

_S3_LOCATION_HELPER_DUMP_DIR = (
    Path(__file__).resolve().parent
    / "testLocation"
    / "output"
    / "s3_location_helper_dump"
)


def _s3_dump_location_helper_data(
    scanner: str,
    kind: str,
    payload: Any,
) -> None:
    """
    Passive JSON dump for interface capture.

    kind:
      - "input"  : exact visible-tag observation list handed to solver stage
      - "output" : exact location dictionary returned to s3solving_true_location

    Writes both:
      - timestamped history file
      - latest_<kind>_<scanner>.json

    Never raises.
    """
    try:
        _S3_LOCATION_HELPER_DUMP_DIR.mkdir(
            parents=True,
            exist_ok=True,
        )

        ts = str(utility.local_ts() or "")
        safe_ts = re.sub(r"[^0-9A-Za-z_.-]+", "_", ts)
        safe_scanner = re.sub(
            r"[^0-9A-Za-z_.-]+",
            "_",
            str(scanner or "unknown"),
        )
        safe_kind = re.sub(
            r"[^0-9A-Za-z_.-]+",
            "_",
            str(kind or "data"),
        )

        record = {
            "dump_kind": safe_kind,
            "scanner": str(scanner or ""),
            "dumped_at": ts,
            "payload": payload,
        }

        history_path = (
            _S3_LOCATION_HELPER_DUMP_DIR
            / f"{safe_ts}_{safe_scanner}_{safe_kind}.json"
        )
        latest_path = (
            _S3_LOCATION_HELPER_DUMP_DIR
            / f"latest_{safe_kind}_{safe_scanner}.json"
        )

        encoded = json.dumps(
            record,
            ensure_ascii=False,
            indent=2,
            default=str,
        )

        history_path.write_text(encoded, encoding="utf-8")
        latest_path.write_text(encoded, encoding="utf-8")

    except Exception:
        # Passive diagnostics must never interfere with live mobility.
        pass


# ===== s3solving_true_location =====

_GEOMETRY_RETRY = "stationary_geometry_retry"


def _stationary_geometry_retry(scanner):
    """One camera-only command within the original S3 transaction.

    The preview emitter rotates the move2scan token and retains the sample for
    a non-mobility-source report.location. No S0 reset, S6 count or new scan.
    """
    report = _load_report_json(scanner)
    if (_last_issued_action(scanner) != "mobility.report.location"
            and report.get("motor_stop_confirmed") is not True):
        _set_state(scanner, S7_STOPPED, "unstable geometry, motor stop unconfirmed")
        return s7stopped(scanner)
    action = "mobility.report.location"
    state = key_state(scanner)
    utility._hset_many(state, {
        "geometry_previous_finished_ts": str(report.get("last_command_finished_ts") or 0),
        "geometry_origin": _last_issued_source(scanner),
        "geometry_stop_required": "1" if report.get("motor_stop_confirmed") is True else "0",
    })
    _save_last_issued_command(scanner, action=action, args={})
    _save_outgoing_command_preview(scanner, action=action, args={}, source=_GEOMETRY_RETRY)
    detail = "unstable geometry: one stationary location retry"
    _set_state(scanner, S1_WAITING_REPORT, detail)
    _start_s1_timer(scanner)
    append_trace_event(event="stationary_geometry_retry", scanner=scanner,
                       trace_id=_trace_active_id(scanner), data={"action": action})
    return dict(status="retry", state=S1_WAITING_REPORT, detail=detail)


def s3solving_true_location(scanner: str) -> Dict[str, Any]:
    retry = _last_issued_source(scanner) == _GEOMETRY_RETRY
    loc = _s3_solve_true_location(scanner, guarded=True)

    summary = _trace_location_summary(loc)
    summary["geometry_guard"] = loc.get("geometry_guard")
    summary["stationary_retry"] = retry
    # Passive telemetry only; never use robot calibration in command planning.
    try:
        capture = _load_report_json(scanner).get("last_location_result") or {}
        summary["c2"] = {r: ((capture.get(r) or {}).get("apriltag") or {}).get("c2")
                         for r in ("front", "rear")}
        if isinstance(capture.get("movement_evidence"), dict):
            summary["movement_evidence"] = capture["movement_evidence"]
    except Exception:
        pass
    append_trace_event(
        event="s3_pose_solved",
        scanner=scanner,
        trace_id=_trace_active_id(scanner),
        data=summary,
    )

    # Passive boundary capture: exact output returned by the current
    # location solver into the existing S3 orchestration.
    _s3_dump_location_helper_data(
        scanner,
        "output",
        loc,
    )

    # ---------------------------------------------------------
    report = _load_report_json(scanner)
    source = _last_issued_source(scanner)
    ctx = move2scan.current(scanner)
    if _short_report(report) or source in move2scan.CHECKS or ctx.get("recovery"):
        valid = loc.get("location_ok") is True and not loc.get("stationary_retry_required")
        if not valid:
            return _short_failure(scanner, report, source, ctx, str(loc.get("detail")))
        if source == move2scan.YAW_CHECK:
            if not _reliable_pose(loc) or _get_correction_counter(scanner) != 0:
                return _guard_stop(scanner, "yaw recovery requires reliable stationary pose")
            # S5 still applies its own confidence, residual and path gates.
            if not _yaw_residual_ok(scanner, loc):
                return _guard_stop(scanner, "yaw recovery exceeds first correction limit")
    if retry and not loc.get("location_ok"):
        _set_state(scanner, S7_STOPPED, "stationary localization exhausted: " + str(loc.get("detail")))
        return s7stopped(scanner)
    if loc.get("stationary_retry_required"):
        return _stationary_geometry_retry(scanner)

    # Case A: AprilTag solve succeeds -> update true and continue to S5
    # ---------------------------------------------------------
    if loc.get("location_ok") is True:
        _s3_save_true_location(scanner, loc)
        _update_10s_report(scanner)

        # A script-run mobility.report.location command is a precondition.
        # It refreshes true pose. It initializes planned=true only when planned
        # is missing, such as after mobility_init/manual reset. During normal
        # operation, planned remains the script target and must not be
        # overwritten by a location refresh.
        issued_source = _last_issued_source(scanner)

        # A timeout recovery may change the issued source to recovery_report
        # or recovery_visibility_turn. It does not turn a report-only request
        # into a movement intent. Preserve its return-to-idle behavior.
        report_only_recovery = (
            _is_location_recovery_source(issued_source)
            and utility._hget(key_state(scanner), "last_s0_command_action", "")
            == "mobility.report.location"
        )
        origin = utility._hget(key_state(scanner), "geometry_origin", "") if retry else issued_source
        if _is_location_precondition_source(origin) or report_only_recovery:
            planned_before = _load_planned(scanner)
            planned_initialized = False

            if not _is_loc_ok(planned_before):
                planned = {
                    "location_ok": True,
                    "x_m": float(loc["x_m"]),
                    "y_m": float(loc["y_m"]),
                    "heading_deg": utility._deg_norm_360(float(loc["heading_deg"])),
                }
                _save_planned(scanner, planned)
                planned_initialized = True

            _clear_pending_sequence(scanner)
            _clear_outgoing_command_preview(scanner)
            _reset_correction_counter(scanner)
            utility._hset_many(
                key_state(scanner),
                {
                    "collision_veto_count": "0",
                    "busy_count": "0",
                    "exec_fail_count": "0",
                    "stop_experiment": "false",
                    "stop_reason": "",
                    "robot_safety_state": "NORMAL",
                    "last_error_code": "",
                    "last_error_detail": "",
                    "s2_entry_reason": "",
                    "last_report_location_planned_update": (
                        "initialized_from_true" if planned_initialized else "preserved_existing_planned"
                    ),
                },
            )
            _clear_location_recovery_fields(scanner)
            detail = (
                "location precondition solved; planned initialized from true"
                if planned_initialized
                else "location precondition solved; planned preserved"
            )
            _set_state(scanner, S0_IDLE, detail)
            return s0idle(scanner)

        # Recovery success: true pose is updated, but planned pose is deliberately
        # left unchanged so S5 can correct from recovered true -> original planned.
        if _is_location_recovery_source(issued_source):
            utility._hset_many(
                key_state(scanner),
                {
                    "need_location_recovery": "false",
                    "location_recovery_phase": "solved",
                    "robot_safety_state": "NORMAL",
                },
            )

        _set_state(scanner, S5_COMPUTING_CORRECTION, "true location solved")
        if move2scan.current(scanner):
            return s5computing_correction(scanner, measured=loc)
        return run_state_machine(scanner)

    # Macro launch and landing decisions require measured AprilTag poses. Never
    # propagate the previous true pose during an active macro transaction.
    if _site_macro_active(scanner):
        detail = str(loc.get("detail") or "site macro location solve failed")
        _set_state(scanner, S7_STOPPED, f"site macro requires fresh AprilTag location: {detail}")
        return s7stopped(scanner)

    # ---------------------------------------------------------
    # Case B0: report.location failed
    # ---------------------------------------------------------
    # A failed mobility.report.location must not propagate old true pose and
    # must not continue to S5.  If it was an accident diagnostic report, S4
    # may advance to the single visibility turn.  If it was a precondition,
    # S4 may also use the same single visibility turn as a last location probe.
    if _last_issued_action(scanner) == "mobility.report.location":
        detail = loc.get("detail", "location report failed")
        issued_source = _last_issued_source(scanner)
        context = "precondition" if _is_location_precondition_source(issued_source) else "accident"

        utility._hset_many(
            key_state(scanner),
            {
                "need_location_recovery": "true",
                "location_recovery_context": context,
                "location_recovery_phase": "need_visibility_turn",
                "robot_safety_state": "LOCATION_RECOVERY_NEEDED",
                "true_propagation_applied": "false",
                "true_propagation_detail": detail,
                "true_propagation_time": utility.local_ts(),
                "need_location_retry": "false",
            },
        )
        _set_state(scanner, S4_WAITING_LOCATION_RETRY, f"location report solve failed: {detail}")
        return run_state_machine(scanner)

    # ---------------------------------------------------------
    # Case B: no AprilTag solve -> propagate true by last issued command
    # If propagation succeeds, continue to S5 as well.
    # S3 no longer decides "done"; S5 owns that responsibility now.
    # ---------------------------------------------------------
    if (
        _latest_report_location_result_ok(scanner)
        and _propagation_allowed(scanner)
        and _should_propagate_true(scanner)
    ):
        propagated = _propagate_true_by_last_command(scanner)
        if _is_loc_ok(propagated):
            append_trace_event(
                event="s3_pose_propagated",
                scanner=scanner,
                trace_id=_trace_active_id(scanner),
                data={
                    "source": "last_issued_command",
                    "propagated_pose": propagated,
                    "solver_failure": _trace_location_summary(loc),
                },
            )
            utility._hset_many(
                key_state(scanner),
                {
                    "true_propagation_applied": "true",
                    "true_propagation_detail": loc.get("detail", ""),
                    "true_propagation_time": utility.local_ts(),
                },
            )
            _update_10s_report(scanner)
            _set_state(scanner, S5_COMPUTING_CORRECTION, "true propagated, continue to s5")
            return run_state_machine(scanner)

    # ---------------------------------------------------------
    # Case C: cannot solve and cannot propagate -> retry path
    # ---------------------------------------------------------
    propagation_reason = loc.get("detail", "")
    if not _propagation_allowed(scanner):
        propagation_reason = f"{propagation_reason}; propagation disabled by unexpected-event history"
    elif not _latest_report_location_result_ok(scanner):
        propagation_reason = f"{propagation_reason}; latest location_result.ok is false"
    elif not _should_propagate_true(scanner):
        propagation_reason = f"{propagation_reason}; propagation precondition failed"

    utility._hset_many(
        key_state(scanner),
        {
            "true_propagation_applied": "false",
            "true_propagation_detail": propagation_reason,
            "true_propagation_time": utility.local_ts(),
        },
    )
    _set_state(scanner, S4_WAITING_LOCATION_RETRY, f"solve failed: {propagation_reason}")
    return run_state_machine(scanner)

def _s3_solve_true_location(scanner: str, *, guarded=False) -> Dict[str, Any]:
    """
    S3 keeps report loading and normalized AprilTag extraction.
    robot_location_helper owns tag-map loading and pose solving.
    """
    visible = _s3_extract_visible_tags(scanner)

    # Keep passive boundary capture for early live verification.
    _s3_dump_location_helper_data(
        scanner,
        "input",
        visible,
    )

    # Registration calls this helper without the runtime guard.
    solver = solve_guarded_location if guarded else solve_robot_location
    loc = solver(
        visible_tags=visible,
        sample_uid=f"s3_{scanner}_{utility.local_ts()}",
    )

    # Sparse localization rare-case logging is explicit and side-effect isolated.
    rare_reasons = list(
        loc.get("rare_case_reasons")
        or []
    )

    _log_location_rare_case_noexcept(
        scanner,
        reasons=rare_reasons,
        location_result=loc,
        context={
            "state": S3_SOLVING_TRUE_LOCATION,
            "phase": "after_location_solve",
        },
    )

    return loc

def _s3_extract_visible_tags(scanner: str) -> list[Dict[str, Any]]:
    """
    Parse dual-camera observations from latest mobility report.

    AprilTag calibrated measurements are interpreted as measurements
    at the camera center.

    Mechanical camera offsets are carried forward for later conversion
    from camera position to robot-center position.
    """

    report = _load_report_json(scanner)

    loc = report.get("last_location_result") or {}
    if not isinstance(loc, dict) or not bool(loc.get("ok")):
        return []

    apr = loc.get("apriltag") or {}
    if not isinstance(apr, dict) or not bool(apr.get("ok")):
        return []

    tags = apr.get("tags") or []
    if not isinstance(tags, list):
        return []

    camera_cfg = {
        "front": {
            "heading_offset_deg": 0.0,
            "forward_offset_m": 0.055,
        },
        "rear": {
            "heading_offset_deg": 180.0,
            "forward_offset_m": -0.075,
        },
    }

    out = []

    for t in tags:
        if not isinstance(t, dict):
            continue

        try:
            camera_role = str(t.get("camera_role") or "").strip().lower()
            if camera_role not in camera_cfg:
                continue

            # KEEP calibrated_pose exactly as today
            pose = t.get("calibrated_pose") or {}
            if not isinstance(pose, dict):
                continue

            angle_deg_cw = float(pose["angle_deg"])

            out.append({
                "id": int(t["id"]),

                "camera_role": camera_role,

                "camera_offset_deg":
                    float(camera_cfg[camera_role]["heading_offset_deg"]),

                "camera_forward_offset_m":
                    float(camera_cfg[camera_role]["forward_offset_m"]),

                "distance_m":
                    float(pose["distance_m"]),

                "angle_deg_cw":
                    angle_deg_cw,

                "yaw_deg":
                    float(pose["yaw_deg"]) if pose.get("yaw_deg") is not None else None,

                "bearing_robot_deg_ccw":
                    utility._wrap_angle_deg(
                        float(camera_cfg[camera_role]["heading_offset_deg"])
                        - angle_deg_cw
                    ),

                "snapshot_path":
                    str(t.get("snapshot_path") or ""),
            })

        except Exception:
            continue

    return out

def _s3_solve_single_tag(
    obs: Dict[str, Any],
    tag_world: Dict[str, Any]
) -> Dict[str, Any]:

    tag_x = float(tag_world["x_m"])
    tag_y = float(tag_world["y_m"])
    tag_yaw_world = float(tag_world["yaw_deg"])

    distance_m = float(obs["distance_m"])
    angle_deg_cw = float(obs["angle_deg_cw"])
    yaw_deg = float(obs["yaw_deg"])

    camera_role = str(obs.get("camera_role") or "")
    camera_offset_deg = float(obs.get("camera_offset_deg") or 0.0)

    camera_forward_offset_m = float(
        obs.get("camera_forward_offset_m") or 0.0
    )

    # ---------------------------------------------------------
    # Solve robot heading
    # ---------------------------------------------------------

    yaw_corrected_deg = yaw_deg - angle_deg_cw

    camera_heading_deg = utility._deg_norm_360(
        tag_yaw_world + 180.0 - yaw_corrected_deg
    )

    robot_heading_deg = utility._deg_norm_360(
        camera_heading_deg - camera_offset_deg
    )

    # ---------------------------------------------------------
    # Bearing from robot toward tag
    # ---------------------------------------------------------

    bearing_robot_to_tag_deg_ccw = utility._wrap_angle_deg(
        camera_offset_deg - angle_deg_cw
    )

    world_bearing_deg = utility._deg_norm_360(
        robot_heading_deg + bearing_robot_to_tag_deg_ccw
    )

    world_bearing_rad = utility._deg_to_rad(world_bearing_deg)

    # ---------------------------------------------------------
    # First solve CAMERA position
    # ---------------------------------------------------------

    camera_x = tag_x - distance_m * math.cos(world_bearing_rad)
    camera_y = tag_y - distance_m * math.sin(world_bearing_rad)

    # ---------------------------------------------------------
    # Convert CAMERA position -> ROBOT CENTER position
    # ---------------------------------------------------------

    robot_heading_rad = utility._deg_to_rad(robot_heading_deg)

    robot_x = (
        camera_x
        - camera_forward_offset_m * math.cos(robot_heading_rad)
    )

    robot_y = (
        camera_y
        - camera_forward_offset_m * math.sin(robot_heading_rad)
    )

    return {
        "tag_id": int(obs["id"]),

        "camera_role": camera_role,

        "camera_offset_deg": camera_offset_deg,

        "camera_forward_offset_m": camera_forward_offset_m,

        "camera_x_m": camera_x,
        "camera_y_m": camera_y,

        "x_m": robot_x,
        "y_m": robot_y,

        "heading_deg": robot_heading_deg,

        "distance_m": distance_m,

        "angle_deg_cw": angle_deg_cw,

        "yaw_deg": yaw_deg,

        "bearing_robot_deg_ccw":
            bearing_robot_to_tag_deg_ccw,

        "snapshot_path":
            str(obs.get("snapshot_path") or ""),

        "yaw_corrected_deg":
            yaw_corrected_deg,
    }

def _s3_candidate_pos_distance(c0: Dict[str, Any], c1: Dict[str, Any]) -> float:
    return math.hypot(float(c0["x_m"]) - float(c1["x_m"]), float(c0["y_m"]) - float(c1["y_m"]))

def _s3_candidate_heading_distance(c0: Dict[str, Any], c1: Dict[str, Any]) -> float:
    return abs(_angle_diff_deg(float(c0["heading_deg"]), float(c1["heading_deg"])))

def _s3_candidate_weight(c: Dict[str, Any]) -> float:
    """
    Observation quality weight.

    Higher confidence:
      - tag near camera center
      - shorter distance

    Lower confidence:
      - tag near FOV edge
      - longer distance

    Never returns zero for a valid candidate.
    """
    angle = abs(float(c.get("angle_deg_cw", 0.0)))
    dist = max(0.2, float(c.get("distance_m", 1.0)))

    angle_w = max(0.15, 1.0 - angle / 45.0)
    dist_w = 1.0 / math.sqrt(dist)

    return float(angle_w * dist_w)

def _s3_weighted_circular_mean_deg(vals: list[float], weights: list[float]) -> float:
    sx = 0.0
    sy = 0.0

    for v, w in zip(vals, weights):
        rad = math.radians(float(v))
        sx += float(w) * math.cos(rad)
        sy += float(w) * math.sin(rad)

    if abs(sx) < 1e-12 and abs(sy) < 1e-12:
        return utility._deg_norm_360(float(vals[0]))

    return utility._deg_norm_360(math.degrees(math.atan2(sy, sx)))

def _s3_weighted_mean(vals: list[float], weights: list[float]) -> float:
    wsum = sum(float(w) for w in weights)
    if wsum <= 0:
        return sum(float(v) for v in vals) / max(1, len(vals))
    return sum(float(v) * float(w) for v, w in zip(vals, weights)) / wsum

def _s3_candidate_residuals(cands: list[Dict[str, Any]], x: float, y: float, h: float) -> list[Dict[str, Any]]:
    out = []
    for c in cands:
        d = dict(c)
        d["position_residual_m"] = float(math.hypot(float(c["x_m"]) - x, float(c["y_m"]) - y))
        d["heading_residual_deg"] = float(abs(_angle_diff_deg(float(c["heading_deg"]), h)))
        out.append(d)
    return out

def _s3_fuse_candidates(cands: list[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Best-effort AprilTag candidate fusion.

    Calibration philosophy:
    - Return the best pose estimate whenever possible.
    - Do not fail just because candidates are noisy.
    - Remove only hard outliers that are fundamentally inconsistent.
    - Keep full diagnostics so calibration can reveal which tags/cameras are weak.
    """
    if not cands:
        return {
            "location_ok": False,
            "detail": "no candidates",
            "tags_used": [],
            "tag_count": 0,
            "solver_stage": "best_effort_fusion",
            "source": "apriltag",
            "updated_at": utility.local_ts(),
        }

    if len(cands) == 1:
        c = cands[0]
        return {
            "location_ok": True,
            "x_m": float(c["x_m"]),
            "y_m": float(c["y_m"]),
            "heading_deg": utility._deg_norm_360(float(c["heading_deg"])),
            "source": "apriltag",
            "tags_used": [c["tag_id"]],
            "tag_count": 1,
            "solver_stage": "single_tag_best_effort",
            "updated_at": utility.local_ts(),
            "detail": "single-tag estimate",
            "candidates": cands,
            "used_candidates": cands,
            "hard_outliers": [],
            "soft_outliers": [],
        }

    # ---------------------------------------------------------
    # Pass 1: initial weighted estimate from all candidates
    # ---------------------------------------------------------
    weights0 = [_s3_candidate_weight(c) for c in cands]

    x0 = _s3_weighted_mean([float(c["x_m"]) for c in cands], weights0)
    y0 = _s3_weighted_mean([float(c["y_m"]) for c in cands], weights0)
    h0 = _s3_weighted_circular_mean_deg([float(c["heading_deg"]) for c in cands], weights0)

    diag0 = _s3_candidate_residuals(cands, x0, y0, h0)

    # ---------------------------------------------------------
    # Pass 2: remove only hard outliers.
    #
    # These thresholds should be loose. They mean:
    # "This candidate is too far from the voting majority to be treated
    #  as noisy data."
    # ---------------------------------------------------------
    HARD_POS_OUTLIER_M = max(1.0, 3.0 * MULTI_TAG_POS_THRESH_M)
    HARD_HEADING_OUTLIER_DEG = max(45.0, 2.5 * MULTI_TAG_HEADING_THRESH_DEG)

    kept = []
    hard_outliers = []

    for c, d in zip(cands, diag0):
        pos_bad = float(d["position_residual_m"]) > HARD_POS_OUTLIER_M
        heading_bad = float(d["heading_residual_deg"]) > HARD_HEADING_OUTLIER_DEG

        if pos_bad and heading_bad:
            hard_outliers.append(d)
        else:
            kept.append(c)

    # Never allow hard-outlier filtering to remove everything.
    if not kept:
        kept = list(cands)
        hard_outliers = []

    # ---------------------------------------------------------
    # Pass 3: final weighted estimate from kept candidates
    # ---------------------------------------------------------
    weights = [_s3_candidate_weight(c) for c in kept]

    x = _s3_weighted_mean([float(c["x_m"]) for c in kept], weights)
    y = _s3_weighted_mean([float(c["y_m"]) for c in kept], weights)
    h = _s3_weighted_circular_mean_deg([float(c["heading_deg"]) for c in kept], weights)

    used_diag = _s3_candidate_residuals(kept, x, y, h)

    for d, w in zip(used_diag, weights):
        d["weight"] = float(w)

    soft_outliers = []
    for d in used_diag:
        if (
            float(d["position_residual_m"]) > MULTI_TAG_POS_THRESH_M
            or float(d["heading_residual_deg"]) > MULTI_TAG_HEADING_THRESH_DEG
        ):
            soft_outliers.append(d)

    detail_parts = []
    if hard_outliers:
        detail_parts.append(f"ignored {len(hard_outliers)} hard outlier(s)")
    if soft_outliers:
        detail_parts.append(f"{len(soft_outliers)} soft outlier(s) kept in fusion")
    if not detail_parts:
        detail_parts.append("best-effort fusion ok")

    return {
        "location_ok": True,
        "x_m": float(x),
        "y_m": float(y),
        "heading_deg": float(h),
        "source": "apriltag",
        "tags_used": [c["tag_id"] for c in kept],
        "tag_count": len(kept),
        "solver_stage": "best_effort_fusion",
        "updated_at": utility.local_ts(),
        "detail": "; ".join(detail_parts),
        "candidates": cands,
        "used_candidates": used_diag,
        "hard_outliers": hard_outliers,
        "soft_outliers": soft_outliers,
    }

def _s3_save_true_location(scanner: str, loc: Dict[str, Any]) -> None:
    utility._hset_many(
        key_pose(scanner),
        {
            "true_location_json": loc,
        },
    )
    utility._hset_many(
        key_time(scanner),
        {
            "true_location_updated_at": utility.local_ts(),
        },
    )
    # Evidence for the separate preparation adapter only. Ordinary operation
    # has no scope and remains unchanged. Never let diagnostics change S3 flow.
    try:
        scope = utility._hget(key_state(scanner), "preparation_scope", "")
        if scope:
            report = _load_report_json(scanner)
            utility._hset_many(key_pose(scanner), {
                "preparation_evidence_json": {
                    "scope": scope,
                    "solve_id": uuid.uuid4().hex,
                    "pose": loc,
                    "report": report,
                    "issued_at": utility._hget(key_time(scanner), "last_planned_command_issued_at", ""),
                    "solved_at": utility.local_ts(),
                },
            })
    except Exception:
        # Missing evidence makes preparation fail closed, never fall back
        # to an old or predicted pose in the preparation adapter.
        pass

def _propagation_allowed(scanner: str) -> bool:
    # Requested translation and heading need not match a shortened command.
    capture = _load_report_json(scanner).get("last_location_result") or {}
    evidence = capture.get("movement_evidence") if isinstance(capture, dict) else None
    if isinstance(evidence, dict) and evidence.get("c5"):
        return False
    state_hash = key_state(scanner)

    busy_count = int(utility._hget(state_hash, "busy_count", "0") or "0")
    collision_veto_count = int(utility._hget(state_hash, "collision_veto_count", "0") or "0")
    exec_fail_count = int(utility._hget(state_hash, "exec_fail_count", "0") or "0")

    return _unexpected_event_sum(
        busy_count=busy_count,
        collision_veto_count=collision_veto_count,
        exec_fail_count=exec_fail_count,
    ) == 0


# ===== s4waiting_location_retry =====

def s4waiting_location_retry(scanner: str) -> Dict[str, Any]:
    result = _s4_handle_location_retry(scanner)

    transition_to = result["transition_to"]
    _set_state(scanner, transition_to, result["detail"])

    if transition_to == S1_WAITING_REPORT:
        _start_s1_timer(scanner)
        out = {
            "state": transition_to,
            "status": result["status"],
            "detail": result["detail"],
        }
        if "last_retry_requested_at" in result:
            out["last_retry_requested_at"] = result["last_retry_requested_at"]
        return out

    if transition_to in (S0_IDLE, S4_WAITING_LOCATION_RETRY):
        return {
            "state": transition_to,
            "status": result["status"],
            "detail": result["detail"],
        }

    return run_state_machine(scanner)

def _s4_handle_location_retry(scanner: str) -> Dict[str, Any]:
    state_hash = key_state(scanner)
    time_hash = key_time(scanner)

    stop_experiment = (utility._hget(state_hash, "stop_experiment", "false").lower() == "true")
    stop_reason = utility._hget(state_hash, "stop_reason", "")
    need_location_recovery = (utility._hget(state_hash, "need_location_recovery", "false").lower() == "true")

    context = str(utility._hget(state_hash, "location_recovery_context", "") or "").strip()
    phase = str(utility._hget(state_hash, "location_recovery_phase", "") or "").strip()
    visibility_turn_count = utility._to_int(utility._hget(state_hash, "visibility_turn_count", "0"), 0)

    # If policy already says stop, go straight to stopped.
    if stop_experiment:
        return {
            "status": "stop",
            "transition_to": S7_STOPPED,
            "detail": stop_reason or "policy requested stop",
        }

    # If no recovery is needed anymore, return to idle.
    if not need_location_recovery:
        return {
            "status": "ok",
            "transition_to": S0_IDLE,
            "detail": "no location recovery needed",
        }

    now_ts = utility.local_ts()

    # Accident path: first use a harmless report.location diagnostic probe
    # before changing heading.  This does not consume visibility_turn_count.
    if context in ("accident", "collision", "exec_failure", "timeout") and phase in ("", "need_report_location"):
        action = "mobility.report.location"
        args: Dict[str, Any] = {}

        _trace_begin_direct_command(
            scanner,
            action=action,
            args=args,
            source="location_recovery_report",
        )

        _save_outgoing_command_preview(
            scanner,
            action=action,
            args=args,
            source="location_recovery_report",
        )

        _save_last_issued_command(
            scanner,
            action=action,
            args=args,
        )

        utility._hset_many(
            state_hash,
            {
                "need_location_recovery": "false",
                "location_recovery_context": context or "accident",
                "location_recovery_phase": "after_report_location",
                "outgoing_command_action": action,
                "outgoing_command_args_json": args,
                "outgoing_command_source": "location_recovery_report",
                "outgoing_command_updated_at": now_ts,
                "last_location_recovery_action": action,
                "last_location_recovery_args_json": args,
            },
        )

        utility._hset_many(
            time_hash,
            {
                "last_location_recovery_requested_at": now_ts,
            },
        )

        return {
            "status": "retry",
            "transition_to": S1_WAITING_REPORT,
            "detail": "accident recovery report.location issued",
            "last_retry_requested_at": now_ts,
        }

    # Deadspot path and accident-after-report path:
    # issue exactly one +90-degree visibility turn.
    if phase in ("need_visibility_turn", "after_report_location") or context in ("deadspot", "precondition"):
        if visibility_turn_count < VISIBILITY_TURN_LIMIT:
            new_visibility_turn_count = visibility_turn_count + 1
            action = "mobility.turn"
            args = {"angle_deg": float(VISIBILITY_TURN_ANGLE_DEG)}

            source = (
                "location_precondition_visibility_turn"
                if context == "precondition"
                else "location_recovery_visibility_turn"
            )

            _trace_begin_direct_command(
                scanner,
                action=action,
                args=args,
                source=source,
            )

            _save_outgoing_command_preview(
                scanner,
                action=action,
                args=args,
                source=source,
            )

            _save_last_issued_command(
                scanner,
                action=action,
                args=args,
            )

            utility._hset_many(
                state_hash,
                {
                    "need_location_recovery": "false",
                    "location_recovery_context": context or "deadspot",
                    "location_recovery_phase": "after_visibility_turn",
                    "visibility_turn_count": str(new_visibility_turn_count),
                    "last_visibility_turn_angle_deg": str(float(VISIBILITY_TURN_ANGLE_DEG)),
                    "outgoing_command_action": action,
                    "outgoing_command_args_json": args,
                    "outgoing_command_source": source,
                    "outgoing_command_updated_at": now_ts,
                    "last_location_recovery_action": action,
                    "last_location_recovery_args_json": args,
                },
            )

            utility._hset_many(
                time_hash,
                {
                    "last_location_recovery_requested_at": now_ts,
                },
            )

            return {
                "status": "retry",
                "transition_to": S1_WAITING_REPORT,
                "detail": f"visibility turn issued, visibility_turn_count={new_visibility_turn_count}",
                "last_retry_requested_at": now_ts,
            }

        return {
            "status": "stop",
            "transition_to": S7_STOPPED,
            "detail": f"location recovery exhausted, visibility_turn_count={visibility_turn_count}",
        }

    # If we arrive here after a visibility turn already failed, do not send
    # report.location from the same heading.  The turn report already observed it.
    return {
        "status": "stop",
        "transition_to": S7_STOPPED,
        "detail": f"location recovery exhausted in phase={phase}, context={context}",
    }


# ===== s5computing_correction/ compute-next-command =====

def _s5_stop_experiment(
    scanner: str,
    *,
    detail: str,
    error: Dict[str, Any],
    correction_detail: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    Strict runtime safety stop from S5.

    Used when S5 has enough runtime information to decide the current
    experiment should not continue. This does not replace pre-flight safety;
    it only handles runtime conditions such as post-correction non-convergence
    and existing S5 static/dynamic path safety failures.
    """
    _clear_pending_sequence(scanner)
    _clear_outgoing_command_preview(scanner)
    _clear_s0_command_arg_overrides(scanner)

    from tools.preparation.route_truncation import failure
    if not failure(scanner, detail):
        _save_stop(True, detail)

    utility._hset_many(
        key_state(scanner),
        {
            "stop_experiment": "true",
            "stop_reason": detail[:300],
            "robot_safety_state": "UNSAFE_STOP",
            "s5_runtime_safety_stop_json": {
                "detail": detail,
                "error": error or {},
                "correction_detail": correction_detail or {},
            },
        },
    )

    out = {
        "status": "stop",
        "transition_to": S7_STOPPED,
        "detail": detail,
        "error": error or {},
        "pending_sequence": [],
    }
    if correction_detail is not None:
        out["correction_detail"] = correction_detail
    return out


def _s5_clear_runtime_safety_stop(scanner: str) -> None:
    """
    Clear stale S5 runtime-safety diagnostics at the beginning of each S5 run.

    _s5_stop_experiment() writes a fresh value if this S5 evaluation actually
    stops. Successful S5 evaluations should not carry an old stop record from a
    previous test or command.
    """
    utility._hset_many(
        key_state(scanner),
        {
            "s5_runtime_safety_stop_json": "",
        },
    )


def s5computing_correction(scanner: str, *, measured=None) -> Dict[str, Any]:
    _s5_clear_runtime_safety_stop(scanner)

    result = _s5_compute_correction(scanner)
    if measured is not None:
        move2scan.resolve(scanner, measured, result)

    transition_to = result["transition_to"]
    _set_state(scanner, transition_to, result["detail"])

    if transition_to == S0_IDLE:
        _s5_clear_runtime_safety_stop(scanner)
        return {
            "state": transition_to,
            "status": result["status"],
            "detail": result["detail"],
            "error": result["error"],
            "pending_sequence": result["pending_sequence"],
            **({"correction_detail": result["correction_detail"]} if "correction_detail" in result else {}),
        }

    return run_state_machine(scanner)

def _stationary_scan(scanner, err):
    # A no-op move still needs a physical scan, then a fresh pose and S5 decision.
    seq = [{"action": "mobility.report.location", "args": {}}]
    _save_pending_sequence(scanner, seq, "stationary_move2scan")
    return dict(status="ok", transition_to=S6_ISSUING_CORRECTION, detail="stationary move2scan",
                error=err, pending_sequence=seq)


def _s5_compute_correction(scanner: str) -> Dict[str, Any]:
    true_loc = _load_true(scanner)
    planned_loc = _load_planned(scanner)

    if not _is_loc_ok(planned_loc):
        return {
            "status": "stop",
            "transition_to": S7_STOPPED,
            "detail": "planned location invalid in s5",
            "error": {},
            "pending_sequence": [],
        }

    if not _is_loc_ok(true_loc):
        return {
            "status": "stop",
            "transition_to": S7_STOPPED,
            "detail": "true location invalid in s5",
            "error": {},
            "pending_sequence": [],
        }

    err = _pose_error(true_loc, planned_loc)
    dpos = float(err["dpos_m"])

    correction_count = _get_correction_counter(scanner)
    initial_script_execution = (
        correction_count < 0
    )

    macro_context = _load_site_macro_context(scanner)
    if macro_context and not initial_script_execution:
        macro_cfg = dict(macro_context.get("macro_cfg") or {})
        landing_issue = _site_macro_landing_issue(true_loc, macro_cfg)
        if landing_issue:
            return _s5_stop_experiment(
                scanner,
                detail=landing_issue,
                error={
                    **err,
                    "site_macro_action": macro_context.get("action"),
                    "site_macro_phase": macro_context.get("phase"),
                    "true_location": true_loc,
                    "landing_gate": macro_cfg.get("landing_gate", {}),
                },
            )
        if str(macro_context.get("phase") or "") == "crossing_issued":
            macro_context = _update_site_macro_phase(
                scanner,
                "post_cross_landing_verified",
                landing_true_location=true_loc,
            )

    # ---------------------------------------------------------
    # Entry mode A: initial S5 from S0 after a new script command.
    #
    # The script has already updated planned_location_json once in S0.
    # Confidence must NOT block the initial requested movement.
    #
    # Pure turns are obsolete under the preferred-orientation policy.
    # Therefore only positional movement matters here.
    # ---------------------------------------------------------
    if initial_script_execution:
        if dpos <= config.MOBILITY_POS_IGNORE_THRESH_M:
            if move2scan.current(scanner):
                return _stationary_scan(scanner, err)
            _clear_pending_sequence(scanner)
            _clear_outgoing_command_preview(scanner)

            _clear_site_macro_context(scanner)
            return {
                "status": "ok",
                "transition_to": S0_IDLE,
                "detail": (
                    "initial script command has negligible positional movement; "
                    "pure turn suppressed"
                ),
                "error": err,
                "pending_sequence": [],
            }

    # ---------------------------------------------------------
    # Entry mode B: S5 after S3 following an executed mobility command.
    #
    # Here the operational GO/NO_GO helper owns the correction decision.
    # Heading difference is intentionally ignored by that helper.
    # ---------------------------------------------------------
    else:
        decision = decide_followup_correction(
            location_result=true_loc,
            planned_location=planned_loc,
        )

        combined_reasons = collect_rare_case_reasons(
            location_result=true_loc,
            correction_decision=decision,
        )

        # S3 already logged localization-origin rare reasons.
        # Log here only when the S5 decision contributes a new reason,
        # currently the unusual:
        #   large discrepancy + LOW confidence -> correction blocked
        location_reasons = set(
            true_loc.get("rare_case_reasons")
            or []
        )
        decision_only_reasons = [
            r
            for r in combined_reasons
            if r not in location_reasons
        ]

        _log_location_rare_case_noexcept(
            scanner,
            reasons=decision_only_reasons,
            location_result=true_loc,
            correction_decision=decision,
            context={
                "state": S5_COMPUTING_CORRECTION,
                "phase": "followup_decision",
                "correction_attempt_count":
                    correction_count,
            },
        )

        # -----------------------------------------------------
        # Absolute precision-tolerance gates.
        #
        # correction_count == 0 means the main/scripted physical command has
        # already executed, and S5 is about to issue the first true correction.
        # correction_count >= CORRECTION_ATTEMPT_LIMIT means the single allowed
        # correction has already executed.
        #
        # These gates intentionally run before the confidence-based NO_GO
        # return. LOW confidence must not allow an error above either absolute
        # limit to return silently to idle.
        # -----------------------------------------------------
        first_correction_max_m = float(
            getattr(
                config,
                "MOBILITY_FIRST_CORRECTION_MAX_M",
                0.30,
            )
        )

        if correction_count == 0 and dpos > first_correction_max_m:
            stop_detail = (
                "first correction too large: "
                f"dpos={dpos:.3f}m > "
                f"{first_correction_max_m:.3f}m"
            )
            _trace_followup_decision(
                scanner,
                true_loc=true_loc,
                planned_loc=planned_loc,
                error=err,
                correction_count=correction_count,
                decision=decision,
                outcome="stopped_before_first_correction",
                detail=stop_detail,
            )
            return _s5_stop_experiment(
                scanner,
                detail=stop_detail,
                error={
                    **err,
                    "correction_attempt_count": correction_count,
                    "first_correction_max_m": first_correction_max_m,
                    "followup_decision": decision,
                },
            )

        post_fail_thresh_m = float(
            getattr(
                config,
                "MOBILITY_POST_CORRECTION_FAIL_THRESH_M",
                0.30,
            )
        )

        if correction_count >= CORRECTION_ATTEMPT_LIMIT:
            if dpos > post_fail_thresh_m:
                stop_detail = (
                    "post-correction residual too large: "
                    f"dpos={dpos:.3f}m > "
                    f"{post_fail_thresh_m:.3f}m"
                )
                _trace_followup_decision(
                    scanner,
                    true_loc=true_loc,
                    planned_loc=planned_loc,
                    error=err,
                    correction_count=correction_count,
                    decision=decision,
                    outcome="stopped_after_correction",
                    detail=stop_detail,
                )
                return _s5_stop_experiment(
                    scanner,
                    detail=stop_detail,
                    error={
                        **err,
                        "correction_attempt_count": correction_count,
                        "post_correction_fail_thresh_m": post_fail_thresh_m,
                    },
                )

            _clear_pending_sequence(scanner)
            _clear_outgoing_command_preview(scanner)
            _clear_s0_command_arg_overrides(scanner)
            _clear_site_macro_context(scanner)

            accepted_detail = (
                "post-correction residual accepted: "
                f"dpos={dpos:.3f}m <= "
                f"{post_fail_thresh_m:.3f}m"
            )
            _trace_followup_decision(
                scanner,
                true_loc=true_loc,
                planned_loc=planned_loc,
                error=err,
                correction_count=correction_count,
                decision=decision,
                outcome="accepted_after_correction",
                detail=accepted_detail,
            )

            return {
                "status": "ok",
                "transition_to": S0_IDLE,
                "detail": accepted_detail,
                "error": {
                    **err,
                    "correction_attempt_count": correction_count,
                    "post_correction_fail_thresh_m": post_fail_thresh_m,
                },
                "pending_sequence": [],
            }

        if not bool(decision.get("go")):
            _clear_pending_sequence(scanner)
            _clear_outgoing_command_preview(scanner)
            _clear_site_macro_context(scanner)

            no_go_detail = (
                "follow-up correction NO_GO: "
                f"{decision.get('reason_code', '')}"
            )
            _trace_followup_decision(
                scanner,
                true_loc=true_loc,
                planned_loc=planned_loc,
                error=err,
                correction_count=correction_count,
                decision=decision,
                outcome="accepted_without_correction",
                detail=no_go_detail,
            )

            return {
                "status": "ok",
                "transition_to": S0_IDLE,
                "detail": no_go_detail,
                "error": err,
                "pending_sequence": [],
                "correction_detail": {
                    "followup_decision": decision,
                },
            }

    # ---------------------------------------------------------
    # Build a temporary motion target:
    #
    #   x,y       = stored planned script target
    #   heading   = preferred direction from LUT at that x,y
    #
    # planned_location_json is NOT modified here.
    # ---------------------------------------------------------
    preferred = lookup_preferred_direction(
        x_m=float(planned_loc["x_m"]),
        y_m=float(planned_loc["y_m"]),
    )

    if not bool(preferred.get("ok")):
        _clear_pending_sequence(scanner)
        _clear_outgoing_command_preview(scanner)

        return {
            "status": "stop",
            "transition_to": S7_STOPPED,
            "detail": (
                "preferred-direction lookup failed in s5: "
                f"{preferred.get('detail', '')}"
            ),
            "error": {
                **err,
                "preferred_direction": preferred,
            },
            "pending_sequence": [],
        }

    motion_target = {
        "location_ok": True,
        "x_m": float(planned_loc["x_m"]),
        "y_m": float(planned_loc["y_m"]),
        "heading_deg": utility._deg_norm_360(
            float(preferred["preferred_heading_deg"])
        ),
    }

    action, args, correction_detail = (
        _build_command_from_true_to_target(
            scanner,
            motion_target,
        )
    )

    correction_detail = {
        **(correction_detail or {}),
        "initial_script_execution":
            initial_script_execution,
        "correction_attempt_count":
            correction_count,
        "planned_location_unchanged":
            planned_loc,
        "motion_target":
            motion_target,
        "preferred_direction":
            preferred,
    }

    if not action:
        if initial_script_execution and move2scan.current(scanner):
            return _stationary_scan(scanner, err)
        _clear_pending_sequence(scanner)
        _clear_outgoing_command_preview(scanner)
        _clear_site_macro_context(scanner)

        return {
            "status": "ok",
            "transition_to": S0_IDLE,
            "detail": "no positional command needed",
            "error": err,
            "pending_sequence": [],
            "correction_detail":
                correction_detail,
        }

    # ---------------------------------------------------------
    # Path safety remains in S5.
    # The preferred heading changes only the final turn; path endpoints remain
    # current true x/y -> planned x/y.
    # ---------------------------------------------------------
    action, args = _normalize_mobility_command(
        action,
        args,
    )

    needs_path_check = (
        action in (
            "mobility.turn_move_turn.forward",
            "mobility.turn_move_turn.backward",
        )
        and abs(
            float(
                args.get("distance_m", 0.0)
                or 0.0
            )
        ) > 1e-9
    )

    simulated_target: Dict[str, Any] = {}
    path_summary: Dict[str, Any] = {
        "checked": False,
        "path_ok": None,
        "blocked_count": None,
    }

    if needs_path_check:
        tx = float(true_loc["x_m"])
        ty = float(true_loc["y_m"])

        # This is the pre-existing safety calculation and intentionally keeps
        # its original failure behavior.
        simulated_target = _apply_mobility_command_to_pose(
            true_loc,
            action,
            args,
        )

        px = float(simulated_target["x_m"])
        py = float(simulated_target["y_m"])

        path_ok, blocked, path_debug = (
            _is_path_clear_debug(
                tx,
                ty,
                px,
                py,
                exclude_scanner=scanner,
            )
        )

        # restriction_map.npy is furniture/buffer truth. A site macro never
        # receives an exemption from those cells.
        blocked_cells = list(path_debug.get("blocked_cells", []) or [])

        # Ramp semantics are separate from the static map. Ordinary movements
        # may exit a landing buffer, but may not enter the restriction zone or
        # cross the bump core. The active macro transaction owns its crossing
        # and post-cross correction until completion.
        ramp_issues = []
        if not macro_context:
            ramp_issues = ramp_restriction_movement_issues(
                true_loc,
                simulated_target,
                _load_runtime_ramp_policy(),
            )

        path_summary = {
            "checked": True,
            "path_ok": len(blocked_cells) == 0 and not ramp_issues,
            "blocked_count": len(blocked_cells),
            "ramp_issue_codes": [str(i.get("code") or "") for i in ramp_issues],
            "start": path_debug.get("start", {}),
            "target": path_debug.get("target", {}),
            "static_blocked_count": path_debug.get("static_blocked_count"),
            "dynamic_blocked_count": path_debug.get("dynamic_blocked_count"),
        }

        # Apply continuous clearance even between sampled map cells.
        from tools.preparation.route_truncation import path_conflict
        obstacle = path_conflict(scanner, (tx, ty), (px, py))
        if blocked_cells or ramp_issues or obstacle:
            if not initial_script_execution:
                _trace_followup_decision(
                    scanner,
                    true_loc=true_loc,
                    planned_loc=planned_loc,
                    error=err,
                    correction_count=correction_count,
                    decision=decision,
                    outcome="stopped_path_unsafe",
                    detail="path unsafe in s5",
                )
            return _s5_stop_experiment(
                scanner,
                detail=(
                    f"path unsafe in s5, reserved_by={obstacle}, "
                    f"blocked={len(blocked_cells)}, "
                    f"start_grid="
                    f"{path_debug.get('start', {}).get('grid')}, "
                    f"target_grid="
                    f"{path_debug.get('target', {}).get('grid')}, "
                    f"blocked_cells="
                    f"{blocked_cells[:10]}, "
                    f"ramp_issues={[i.get('code') for i in ramp_issues]}"
                ),
                error={
                    **err,
                    "path_debug": path_debug,
                    "blocked_cells": blocked_cells[:30],
                    "ramp_issues": ramp_issues,
                    "action": action,
                    "args": args,
                    "simulated_target":
                        simulated_target,
                },
                correction_detail=correction_detail,
            )

    if not initial_script_execution:
        _trace_followup_decision(
            scanner,
            true_loc=true_loc,
            planned_loc=planned_loc,
            error=err,
            correction_count=correction_count,
            decision=decision,
            outcome="correction_command_computed",
            detail="follow-up correction accepted for issuance",
        )

    if not simulated_target:
        try:
            simulated_target = _apply_mobility_command_to_pose(
                true_loc,
                action,
                args,
            )
        except Exception:
            simulated_target = {}

    _trace_record_s5_command(
        scanner,
        true_loc=true_loc,
        planned_loc=planned_loc,
        motion_target=motion_target,
        action=action,
        args=args,
        simulated_endpoint=simulated_target,
        correction_detail=correction_detail,
        path_summary=path_summary,
    )

    seq = [
        {
            "action": action,
            "args": args,
        }
    ]

    if (initial_script_execution and not macro_context
            and action == "mobility.turn_move_turn.forward" and move2scan.current(scanner)):
        seq[0]["c5_pose"] = true_loc

    _save_pending_sequence(
        scanner,
        seq,
        "computed_by_s5",
    )

    return {
        "status": "ok",
        "transition_to": S6_ISSUING_CORRECTION,
        "detail": (
            f"computed command {action} "
            f"toward preferred heading "
            f"{motion_target['heading_deg']:.1f} deg"
        ),
        "error": err,
        "pending_sequence": seq,
        "correction_detail":
            correction_detail,
    }


# ===== s6issuing_correction =====

def s6issuing_correction(scanner: str) -> Dict[str, Any]:
    result = _s6_issue_correction(scanner)

    transition_to = result["transition_to"]
    _set_state(scanner, transition_to, result["detail"])

    if transition_to == S1_WAITING_REPORT:
        _start_s1_timer(scanner)
        return {
            "state": transition_to,
            "status": result["status"],
            "detail": result["detail"],
            "issued_command": result["issued_command"],
            **({"remaining_count": result["remaining_count"]} if "remaining_count" in result else {}),
            **({"issued_at": result["issued_at"]} if "issued_at" in result else {}),
            **({"correction_count": result["correction_count"]} if "correction_count" in result else {}),
        }

    if transition_to == S0_IDLE:
        return {
            "state": transition_to,
            "status": result["status"],
            "detail": result["detail"],
            "issued_command": result["issued_command"],
            **({"remaining_count": result["remaining_count"]} if "remaining_count" in result else {}),
            **({"issued_at": result["issued_at"]} if "issued_at" in result else {}),
            **({"correction_count": result["correction_count"]} if "correction_count" in result else {}),
        }

    return run_state_machine(scanner)

def _s6_issue_correction(scanner: str) -> Dict[str, Any]:
    seq = _load_pending_sequence(scanner)

    if not seq:
        _clear_pending_sequence(scanner)
        _clear_outgoing_command_preview(scanner)
        _clear_s0_command_arg_overrides(scanner)
        return {
            "status": "ok",
            "transition_to": S0_IDLE,
            "detail": "no pending command to issue",
            "issued_command": {},
        }

    cmd = seq[0]
    rest = seq[1:]

    if not isinstance(cmd, dict):
        _clear_pending_sequence(scanner)
        _clear_outgoing_command_preview(scanner)
        _clear_s0_command_arg_overrides(scanner)
        return {
            "status": "stop",
            "transition_to": S7_STOPPED,
            "detail": "invalid pending command",
            "issued_command": {},
        }

    action = str(cmd.get("action") or "").strip()
    args = cmd.get("args") or {}

    try:
        action, args = _normalize_mobility_command(action, args)
    except Exception as e:
        _clear_pending_sequence(scanner)
        _clear_outgoing_command_preview(scanner)
        _clear_s0_command_arg_overrides(scanner)
        return {
            "status": "stop",
            "transition_to": S7_STOPPED,
            "detail": f"invalid command at s6: {e}",
            "issued_command": {},
        }

    # S0 may attach the one-shot robot-side crossing profile. S5 still owns
    # command computation; the override is consumed immediately after this
    # initial command. Post-cross corrections therefore omit move_profile.
    overrides = _load_s0_command_arg_overrides(scanner)
    if overrides:
        profile = str(overrides.get("move_profile") or "")
        if profile not in {"bump_crossing_up", "bump_crossing_down"}:
            _clear_s0_command_arg_overrides(scanner)
            return {
                "status": "stop",
                "transition_to": S7_STOPPED,
                "detail": f"invalid site macro move_profile at s6: {profile!r}",
                "issued_command": {},
            }
        try:
            pre_turn_compensation_deg = float(
                overrides.get("pre_turn_compensation_deg", 0.0)
            )
            if (
                not math.isfinite(pre_turn_compensation_deg)
                or abs(pre_turn_compensation_deg) > 30.0
            ):
                raise ValueError("outside [-30, 30]")
            if "pre_angle" not in args:
                raise ValueError("crossing command has no pre_angle")
            compensated_pre_angle = (
                float(args["pre_angle"]) + pre_turn_compensation_deg
            )
        except Exception as e:
            _clear_s0_command_arg_overrides(scanner)
            return {
                "status": "stop",
                "transition_to": S7_STOPPED,
                "detail": (
                    "invalid site macro pre-turn compensation at s6: "
                    f"{type(e).__name__}: {e}"
                ),
                "issued_command": {},
            }
        args = {
            **args,
            "pre_angle": compensated_pre_angle,
            "move_profile": profile,
        }
        if _site_macro_active(scanner):
            _update_site_macro_phase(scanner, "crossing_issued")

    # ---------------------------------------------------------
    # S6 is the sole command-issuance state.
    # It must NOT update planned_location_json or true_location_json.
    # ---------------------------------------------------------

    # ---------------------------------------------------------
    # Save outgoing preview
    # ---------------------------------------------------------
    _save_outgoing_command_preview(
        scanner,
        action=action,
        args=args,
        source="mobility",
        c5_pose=cmd.get("c5_pose"),
    )

    # ---------------------------------------------------------
    # Record last issued command
    # This is the command that later S3 may propagate from
    # if AprilTag verification is unavailable.
    # ---------------------------------------------------------
    issued_at = _save_last_issued_command(
        scanner,
        action=action,
        args=args,
    )
    _clear_s0_command_arg_overrides(scanner)

    # ---------------------------------------------------------
    # Increment command/correction counter
    # Counter semantics:
    #   -1 : before any issued command
    #    0 : initial modified command issued
    #   >=1: true correction attempts
    # ---------------------------------------------------------
    count = _inc_correction_counter(scanner)

    utility._hset_many(
        key_state(scanner),
        {
            "correction_attempt_count": str(count),
            "last_correction_issued_at": issued_at,
        },
    )

    append_trace_event(
        event="s6_command_issued",
        scanner=scanner,
        trace_id=_trace_active_id(scanner),
        data={
            "action": action,
            "args": args,
            "issued_at": issued_at,
            "outgoing_command_source": "mobility",
            "correction_attempt_count_after_issue": count,
            "remaining_sequence_count": len(rest),
        },
    )

    # ---------------------------------------------------------
    # Save remaining sequence
    # ---------------------------------------------------------
    _save_pending_sequence(scanner, rest, "remaining_after_issue")

    return {
        "status": "ok",
        "transition_to": S1_WAITING_REPORT,
        "detail": f"issued command {action}",
        "issued_command": {
            "action": action,
            "args": args,
        },
        "remaining_count": len(rest),
        "issued_at": issued_at,
        "correction_count": count,
    }


# ===== s7stopped =====

def s7stopped(scanner: str) -> Dict[str, Any]:
    """Retire this participant. Unresolved stops also latch global motion."""
    reason = utility._hget(key_state(scanner), "state_detail", "")
    reason = str(reason or "").strip() or "manual reset required"

    from tools.preparation.route_truncation import failure
    _cancel_runtime_timers(scanner)
    if not failure(scanner, reason):
        _save_stop(True, reason)

    _clear_pending_sequence(scanner)
    _clear_outgoing_command_preview(scanner)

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
            "s2_entry_reason": "",
            "need_location_recovery": "false",
            "need_location_retry": "false",
            "stop_experiment": "true",
            "stop_reason": reason,
            "robot_safety_state": "UNSAFE_STOP",
        },
    )

    _set_state(scanner, S7_STOPPED, reason)

    return {
        "state": S7_STOPPED,
        "status": "stopped",
        "detail": reason,
    }


# ===== state machine =====

@preparation_guarded
def run_state_machine(scanner: str) -> Dict[str, Any]:
    state = _get_state(scanner)

    if state == S0_IDLE:
        return s0idle(scanner)
    if state == S1_WAITING_REPORT:
        return s1waiting_report(scanner)
    if state == S2_EVALUATING_POLICY:
        return s2evaluating_policy(scanner)
    if state == S3_SOLVING_TRUE_LOCATION:
        return s3solving_true_location(scanner)
    if state == S4_WAITING_LOCATION_RETRY:
        return s4waiting_location_retry(scanner)
    if state == S5_COMPUTING_CORRECTION:
        return s5computing_correction(scanner)
    if state == S6_ISSUING_CORRECTION:
        return s6issuing_correction(scanner)
    if state == S7_STOPPED:
        return s7stopped(scanner)

    _set_state(scanner, S0_IDLE, "invalid state reset")
    return s0idle(scanner)
