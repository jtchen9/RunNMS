from typing import Dict, Any, List, Optional, Tuple
from copy import deepcopy
from pathlib import Path
import hashlib
import json
import os
import re
import subprocess
import asyncio
import logging
from contextvars import ContextVar
import time
import requests
from fastapi import APIRouter
from datetime import timedelta

import config
import utility
from sitemap.CommonCheckers.checker.device_identity import identity_table
from m8mobility_state_store import key_pose, key_state, KEY_STOP
import urllib3
if not getattr(config, "WEB_VERIFY_TLS", True):
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    
class StartupIdentity:
    def __init__(self, policy_path):
        policy = json.loads(Path(policy_path).read_text(encoding="utf-8-sig"))
        self._table = deepcopy(identity_table(policy))
        canonical = json.dumps(self._table, sort_keys=True, separators=(",", ":"))
        self.revision = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self.acknowledged = False

    def attach(self, snapshot):
        """Return a fresh payload; never mutate caller data or the frozen table."""
        payload = dict(snapshot)
        payload.pop("device_identity", None)
        payload.pop("device_identity_revision", None)
        if not self.acknowledged:
            payload["device_identity"] = deepcopy(self._table)
            payload["device_identity_revision"] = self.revision
        return payload

    def acknowledge(self, response):
        """Called only after HTTP success; generic status acceptance is insufficient."""
        if (isinstance(response, dict) and response.get("status") == "ok"
                and response.get("device_identity_ack") == self.revision):
            self.acknowledged = True


# Read exactly once per NMS process. Configuration changes require NMS restart.
startup_identity = StartupIdentity(
    Path(__file__).resolve().parent / "sitemap/CommonCheckers/config/script_policy.json"
)


router = APIRouter()

# ==================
# 5) Northbound (NMS -> Web Server)
# ==================
def _optional_int(value: Any) -> Optional[int]:
    try:
        text = str(value or "").strip()
        return int(text) if text else None
    except Exception:
        return None


def _optional_json_dict(value: Any) -> Optional[Dict[str, Any]]:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        obj = json.loads(text)
    except Exception:
        return None
    return obj if isinstance(obj, dict) else None


def _web_headers() -> Dict[str, str]:
    h: Dict[str, str] = {}
    if config.WEB_API_KEY:
        h["X-API-Key"] = config.WEB_API_KEY
    return h


def _attach_traffic_origin(item: Dict[str, Any], fields: Dict[str, str]) -> None:
    timing = _optional_json_dict(fields.get("traffic_timing_json"))
    if timing:
        item["traffic_timing"] = timing
    for name in ("execution_id", "record_id", "client_role", "server_host", "started_at",
                 "lab_id", "experiment_id", "experiment_session_id"):
        if fields.get(name):
            item[name] = fields[name]
    if fields.get("server_port"):
        item["server_port"] = _optional_int(fields["server_port"])
    if fields.get("iperf_reverse") in ("0", "1"):
        item["iperf_reverse"] = fields["iperf_reverse"] == "1"


def _collect_iperf3_sessions_for_upload(
    budget: int,
    limit: int = 200,
) -> Tuple[List[Dict[str, Any]], List[str], int]:
    rows = config.r.xrange(config.KEY_TRAFFIC_RESULT_STREAM, count=limit)

    out: List[Dict[str, Any]] = []
    ids: List[str] = []
    bad_json_deleted = 0

    for xid, fields in rows:
        raw_json = fields.get("raw_json", "") or "{}"

        protocol = str(fields.get("protocol") or "").strip().lower()
        ac = str(fields.get("ac") or "").strip().lower()
        bitrate = str(fields.get("bitrate") or "").strip()
        packet_size = _optional_int(fields.get("packet_size"))
        parallel = _optional_int(fields.get("parallel"))
        wifi_start = _optional_json_dict(fields.get("wifi_start_json"))
        wifi_end = _optional_json_dict(fields.get("wifi_end_json"))

        reverse_raw = fields.get("reverse", "")
        reverse = None
        if str(reverse_raw).strip() != "":
            reverse = str(reverse_raw).strip() in ("1", "true", "True")

        try:
            raw_obj = json.loads(raw_json)
        except Exception:
            try:
                config.r.xdel(config.KEY_TRAFFIC_RESULT_STREAM, xid)
            except Exception:
                pass
            bad_json_deleted += 1
            continue

        item = {
            "scanner": fields.get("scanner", ""),
            "session_id": fields.get("session_id", ""),
            "completion_time": fields.get("completion_time", ""),
            "time_format": config.TIME_FMT,
            "status": fields.get("status", ""),
            "detail": fields.get("detail", ""),
            "raw": raw_obj,
        }

        _attach_traffic_origin(item, fields)

        if reverse is not None:
            item["reverse"] = reverse

        if protocol:
            item["protocol"] = protocol

        if ac:
            item["ac"] = ac

        if bitrate:
            item["bitrate"] = bitrate

        if packet_size is not None:
            item["packet_size"] = packet_size

        if parallel is not None:
            item["parallel"] = parallel

        if wifi_start is not None:
            item["wifi_start"] = wifi_start

        if wifi_end is not None:
            item["wifi_end"] = wifi_end

        if wifi_start is not None and wifi_end is not None:
            item["wifi_association_changed"] = any(
                wifi_start.get(name) != wifi_end.get(name)
                for name in ("iface", "iface_mac", "ssid", "assoc_bssid", "freq_mhz", "channel", "band")
            )

        item_bytes = utility._json_bytes(item)
        if item_bytes > budget:
            break

        out.append(item)
        ids.append(xid)
        budget -= item_bytes

        if budget <= 0:
            break

    return out, ids, bad_json_deleted


def _collect_ap_traffic_reports_for_upload(
    scanners: List[str],
    budget: int,
    limit_per_ap: int = 200,
) -> Tuple[List[Dict[str, Any]], Dict[str, List[str]], int]:
    out: List[Dict[str, Any]] = []
    ids_by_ap: Dict[str, List[str]] = {}
    bad_json_deleted = 0

    for scanner in scanners:
        stream_key = config.key_ap_uplink_stream(scanner)
        rows = config.r.xrange(stream_key, count=limit_per_ap)

        for xid, fields in rows:
            payload_text = fields.get("payload_text", "") or ""

            try:
                raw_obj = json.loads(payload_text)
            except Exception:
                try:
                    config.r.xdel(stream_key, xid)
                except Exception:
                    pass
                bad_json_deleted += 1
                continue

            meta = config.r.hgetall(config.key_scanner_meta(scanner)) or {}
            ap_alias = (meta.get("ap_alias") or "").strip()
            ap_id = ap_alias or scanner

            item = {
                "ap_id": ap_id,
                "ap_real_id": scanner,
                "scanner": scanner,   # keep for backward compatibility/debug
                "time_format": config.TIME_FMT,
                "raw": raw_obj,
            }

            item_bytes = utility._json_bytes(item)
            if item_bytes > budget:
                return out, ids_by_ap, bad_json_deleted

            out.append(item)
            ids_by_ap.setdefault(scanner, []).append(xid)
            budget -= item_bytes

            if budget <= 0:
                return out, ids_by_ap, bad_json_deleted

    return out, ids_by_ap, bad_json_deleted


def _post_upload_scan_batch(
    items: List[Dict[str, Any]],
    iperf3_sessions: Optional[List[Dict[str, Any]]] = None,
    ap_traffic_reports: Optional[List[Dict[str, Any]]] = None,
    experiment: Optional[Dict[str, Any]] = None,
    ap_qos_reports: Optional[List[Dict[str, Any]]] = None,
) -> Tuple[bool, str, int, int]:
    """
    Returns (ok, detail, accepted, rejected).
    We treat HTTP 2xx + JSON status=ok as ok.
    """
    payload = {
        "schema_version": 2,
        "report_type": "scan_batch",
        "nms_id": config.NMS_ID,
        "lab_id": _northbound_lab_id(),
        "time": utility.local_ts(),
        "time_format": config.TIME_FMT,
        "experiment": experiment or _build_experiment_snapshot(),
        "items": items,
        "iperf3_sessions": iperf3_sessions or [],
        "ap_traffic_reports": ap_traffic_reports or [],
    }

    if ap_qos_reports:
        payload["ap_qos_reports"] = ap_qos_reports
    _stamp_forward(payload)
    body = _upload_json_bytes(payload)
    cap = int(getattr(config, "AP_UPLOAD_MAX_BYTES", 2_000_000) if ap_traffic_reports
              else config.UPLOAD_BATCH_MAX_BYTES)
    if len(body) > cap:
        return False, f"payload too large: {len(body)} bytes; limit={cap}", 0, 0

    try:
        config.r.set(config.KEY_NB_LAST_UPLOAD_PAYLOAD, json.dumps(payload, ensure_ascii=False),
                     ex=config.NB_DEBUG_TTL_SEC)
    except Exception:
        pass

    try:
        headers = _web_headers().copy()
        sent = time.time()
        headers["X-NMS-Send-Epoch"] = str(sent)
        slot = _forward_slot.get()
        if slot is not None:
            slot.setdefault("first_send_epoch", sent)
        resp = requests.post(
            config.WEB_NMS_UPLOAD_URL,
            data=body,
            headers={**headers, "Content-Type": "application/json"},
            timeout=10,
            verify=getattr(config, "WEB_VERIFY_TLS", True),
        )
        resp.raise_for_status()
        j = resp.json()
        if isinstance(j, dict) and j.get("status") == "ok":
            if (any(it.get('monitor_report') is not None for it in items)
                    and j.get('monitor_report_protocol') != 'ax210-minute-report-1'):
                return False, 'web backend lacks monitor receipt protocol; retained', 0, 0
            rejected = int(j.get("rejected") or 0)
            return rejected == 0, ("ok" if rejected == 0 else "web rejected records; retained"), int(j.get("accepted") or 0), rejected
        return False, f"web returned {j}", 0, 0
    except Exception as e:
        return False, f"post failed: {e}", 0, 0

    

def _upload_json_bytes(payload: Dict[str, Any]) -> bytes:
    # Exactly the bytes sent over HTTP; preserve null and avoid escaped UTF-8 bloat.
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _upload_ap_reports_once() -> Dict[str, Any]:
    """Send whole AP reports separately, bounded per cycle and round-robin.

    Never split an AP measurement or delete oversized / failed entries.
    The web backend retains ownership of interpreting the raw report.
    """
    scanners = sorted(config.r.smembers(config.KEY_REGISTRY))
    cursor_key = f"{config.KEY_PREFIX}nb:ap_upload_cursor"
    cursor = config.r.get(cursor_key) or ""
    if cursor in scanners:
        i = scanners.index(cursor) + 1
        scanners = scanners[i:] + scanners[:i]
    result = {"sent_ap_traffic_reports": 0, "ap_upload_attempts": 0,
              "ap_upload_oversized": [], "ap_upload_errors": []}
    cap = int(getattr(config, "AP_UPLOAD_MAX_BYTES", 2_000_000))
    max_posts = int(getattr(config, "AP_UPLOAD_MAX_POSTS_PER_CYCLE", 12))
    experiment = _build_experiment_snapshot()
    for scanner in scanners:
        if result["ap_upload_attempts"] >= max_posts:
            break
        config.r.set(cursor_key, scanner)
        rows = config.r.xrange(config.key_ap_uplink_stream(scanner), count=200)
        for xid, fields in rows:
            if result["ap_upload_attempts"] >= max_posts:
                break
            try:
                raw = json.loads(fields.get("payload_text", ""))
                if not isinstance(raw, dict):
                    raise ValueError("AP report must be an object")
                meta = config.r.hgetall(config.key_scanner_meta(scanner)) or {}
                item = {"ap_id": meta.get("ap_alias") or scanner,
                        "ap_real_id": scanner, "scanner": scanner,
                        "time_format": config.TIME_FMT, "raw": raw}
                # The sender performs the authoritative full-envelope size check.
                if len(_upload_json_bytes(item)) > cap:
                    result["ap_upload_oversized"].append({"scanner": scanner, "id": xid})
                    continue
                result["ap_upload_attempts"] += 1
                ok, detail, _, _ = _post_upload_scan_batch(
                    [], ap_traffic_reports=[item], experiment=experiment)
                if not ok:
                    result["ap_upload_errors"].append({"scanner": scanner, "id": xid, "detail": detail})
                    break
                config.r.xdel(config.key_ap_uplink_stream(scanner), xid)
                result["sent_ap_traffic_reports"] += 1
            except Exception as exc:
                result["ap_upload_errors"].append({"scanner": scanner, "id": xid, "detail": str(exc)})
                # Retain malformed entries for inspection, but try the next entry.
    config.r.set(f"{config.KEY_PREFIX}nb:ap_upload:last_result", json.dumps(result, ensure_ascii=False))
    return result


def _northbound_upload_once() -> Dict[str, Any]:
    # Preserve existing scan / iperf3 behavior, then independently drain AP queues.
    result = _northbound_upload_scans_bounded()
    try:
        from tools.ap_qos import forward
        result.update(forward(config, _build_experiment_snapshot(), _post_upload_scan_batch))
    except Exception as exc:
        result["qos_upload_errors"] = [str(exc)]
        logging.exception("QoS upload retained")
    try:
        result.update(_upload_ap_reports_once())
    except Exception as exc:
        result["ap_upload_errors"] = [{"detail": str(exc)}]
    return result


def _northbound_upload_scans_bounded() -> Dict[str, Any]:
    """Drain multiple size-limited batches; failures never trigger a tight retry."""
    max_posts = max(1, int(getattr(config, 'SCAN_UPLOAD_MAX_POSTS_PER_CYCLE', 40)))
    seconds = max(0.0, float(getattr(config, 'SCAN_UPLOAD_MAX_SECONDS_PER_CYCLE', 40.0)))
    started = time.monotonic()
    totals = dict(status='ok', posts_attempted=0, deleted=0, sent_items=0,
                  accepted=0, rejected=0, sent_iperf3_sessions=0,
                  sent_ap_traffic_reports=0, bad_json_deleted=0,
                  iperf3_bad_json_deleted=0, ap_bad_json_deleted=0, oversize_deleted=0)
    reason = 'post_limit'
    last = {}
    for _ in range(max_posts):
        # An in-flight POST retains its existing 10-second timeout.
        if time.monotonic() - started >= seconds:
            reason = 'time_limit'
            break
        totals['posts_attempted'] += 1
        try:
            last = _northbound_upload_scans_once()
        except Exception as exc:
            last = {'status': 'fail', 'error': str(exc)}
        for key in totals:
            if key not in ('status', 'posts_attempted'):
                totals[key] += int(last.get(key) or 0)
        if last.get('status') != 'ok':
            totals['status'] = 'fail'
            totals['error'] = last.get('error', 'scan upload failed')
            reason = 'failure'
            break
        if not last.get('deleted'):
            # Also avoids repeatedly posting an acknowledged item if XDEL failed.
            reason = 'empty' if not (last.get('sent_items') or last.get('sent_iperf3_sessions')) else 'no_progress'
            break
    totals.update(stop_reason=reason, last_batch=last, time=utility.local_ts())
    try:
        config.r.set(f'{config.KEY_PREFIX}nb:scan_upload:last_result', json.dumps(totals))
    except Exception:
        pass
    return totals


@router.get('/northbound/scan-upload-status', tags=['5 Northbound'])
def scan_upload_status() -> Dict[str, Any]:
    """Last automatic drain result; reading this does not initiate an upload."""
    raw = config.r.get(f'{config.KEY_PREFIX}nb:scan_upload:last_result')
    return json.loads(raw) if raw else {'status': 'not_run'}


def _northbound_upload_scans_once() -> Dict[str, Any]:
    """
    One cycle: build one 1-minute northbound payload from passive producers.

    Ownership:
    - robot scan producers write to nms:uplink:{scanner}
    - iperf3 producer writes to KEY_TRAFFIC_RESULT_STREAM
    - AP producer may later write to its own holding area

    This function is the sole owner that:
    1) reads available data
    2) assembles the 1-minute payload
    3) POSTs /nms/upload_scan_batch
    4) deletes only what was successfully sent
    """
    robots = sorted(list(config.r.smembers(config.KEY_REGISTRY)))
    selected_items: List[Dict[str, Any]] = []
    selected_ids_by_robot: Dict[str, List[str]] = {}

    selected_iperf3_sessions: List[Dict[str, Any]] = []
    selected_iperf3_ids: List[str] = []

    ap_traffic_reports: List[Dict[str, Any]] = []
    selected_ap_ids_by_scanner: Dict[str, List[str]] = {}
    ap_bad_json_deleted = 0

    bad_json_deleted = 0
    oversize_deleted = 0
    iperf3_bad_json_deleted = 0

    experiment_snapshot = _build_experiment_snapshot()

    envelope_base = {
        "schema_version": 2,
        "report_type": "scan_batch",
        "nms_id": config.NMS_ID,
        "lab_id": _northbound_lab_id(),
        "time": utility.local_ts(),
        "time_format": config.TIME_FMT,
        "experiment": experiment_snapshot,
        "items": [],
        "iperf3_sessions": [],
        "ap_traffic_reports": [],
    }
    base_bytes = utility._json_bytes(envelope_base)
    budget = max(0, int(config.UPLOAD_BATCH_MAX_BYTES - base_bytes - 2048))

    # -------------------------
    # 1) Collect robot scan items
    # -------------------------
    for robot in robots:
        stream_key = config.key_uplink_stream(robot)
        if budget <= 0:
            break

        entries = config.r.xrange(stream_key, count=5000)
        for xid, fields in entries:
            if budget <= 0:
                break

            payload_text = fields.get("payload_text", "")
            received_at = fields.get("received_at", "") or utility.local_ts()

            try:
                obj = json.loads(payload_text)
            except (ValueError, TypeError):
                obj = None
            monitor_item = (obj.get('item') if isinstance(obj, dict)
                            and obj.get('schema') == 'ax210-minute-report-1' else None)
            lst = monitor_item.get('entries') if isinstance(monitor_item, dict) else utility._safe_parse_entries_list(payload_text)
            if lst is None:
                try:
                    config.r.xdel(stream_key, xid)
                except Exception:
                    pass
                bad_json_deleted += 1
                continue

            item = {
                "scanner": robot,
                "time": received_at,
                "iface": "",
                "entries": lst,
                "time_format": config.TIME_FMT,
            }
            if isinstance(monitor_item, dict):
                item = {**monitor_item, 'scanner': robot}

            item_bytes = utility._json_bytes(item)
            if item_bytes > config.UPLOAD_BATCH_MAX_BYTES:
                if monitor_item is not None:
                    # Retain evidence if an operator later lowers the upload cap.
                    break
                try:
                    config.r.xdel(stream_key, xid)
                except Exception:
                    pass
                oversize_deleted += 1
                continue

            if item_bytes > budget:
                break

            selected_items.append(item)
            selected_ids_by_robot.setdefault(robot, []).append(xid)
            budget -= item_bytes

    # -------------------------
    # 2) Collect completed iperf3 session results
    # -------------------------
    if budget > 0:
        try:
            selected_iperf3_sessions, selected_iperf3_ids, iperf3_bad_json_deleted = _collect_iperf3_sessions_for_upload(
                budget=budget,
                limit=200,
            )
        except Exception:
            selected_iperf3_sessions, selected_iperf3_ids, iperf3_bad_json_deleted = [], [], 0

    # -------------------------
    # AP reports use a separate bounded upload path; they do not compete
    # with scans and iperf3 results for the same payload budget.
    # -------------------------
    # 4) POST assembled 1-minute payload
    # -------------------------
    ok, detail, accepted, rejected = _post_upload_scan_batch(
        selected_items,
        iperf3_sessions=selected_iperf3_sessions,
        ap_traffic_reports=ap_traffic_reports,
        experiment=experiment_snapshot,
    )

    # -------------------------
    # 5) Delete only what was successfully sent
    # -------------------------
    if ok:
        deleted_total = 0

        for robot, ids in selected_ids_by_robot.items():
            if not ids:
                continue
            try:
                deleted_total += int(config.r.xdel(config.key_uplink_stream(robot), *ids))
                config.r.hset(config.KEY_NB_LAST_UPLOAD, robot, utility.local_ts())
                config.r.hset(config.KEY_NB_LAST_RESULT, robot, f"ok sent={len(ids)}")
            except Exception:
                pass

        if selected_iperf3_ids:
            try:
                deleted_total += int(config.r.xdel(config.KEY_TRAFFIC_RESULT_STREAM, *selected_iperf3_ids))
            except Exception:
                pass

        for scanner, ids in selected_ap_ids_by_scanner.items():
            if not ids:
                continue
            try:
                deleted_total += int(config.r.xdel(config.key_ap_uplink_stream(scanner), *ids))
            except Exception:
                pass

        return {
            "status": "ok",
            "sent_items": len(selected_items),
            "sent_iperf3_sessions": len(selected_iperf3_sessions),
            "sent_ap_traffic_reports": len(ap_traffic_reports),
            "deleted": deleted_total,
            "bad_json_deleted": bad_json_deleted,
            "iperf3_bad_json_deleted": iperf3_bad_json_deleted,
            "ap_bad_json_deleted": ap_bad_json_deleted,
            "oversize_deleted": oversize_deleted,
            "web_detail": detail,
            "accepted": accepted,
            "rejected": rejected,
            "time": utility.local_ts(),
        }

    return {
        "status": "fail",
        "sent_items": len(selected_items),
        "sent_iperf3_sessions": len(selected_iperf3_sessions),
        "sent_ap_traffic_reports": len(ap_traffic_reports),
        "bad_json_deleted": bad_json_deleted,
        "iperf3_bad_json_deleted": iperf3_bad_json_deleted,
        "ap_bad_json_deleted": ap_bad_json_deleted,
        "oversize_deleted": oversize_deleted,

        "error": detail,
        "time": utility.local_ts(),
    }


def _collect_traffic_events(limit: int = 200) -> Tuple[List[Dict[str, Any]], List[str]]:
    rows = config.r.xrange(config.KEY_TRAFFIC_EVENT_STREAM, count=limit)

    out: List[Dict[str, Any]] = []
    ids: List[str] = []

    for xid, fields in rows:
        protocol = str(fields.get("protocol") or "").strip().lower()
        ac = str(fields.get("ac") or "").strip().lower()
        bitrate = str(fields.get("bitrate") or "").strip()
        packet_size = _optional_int(fields.get("packet_size"))
        parallel = _optional_int(fields.get("parallel"))
        wifi_start = _optional_json_dict(fields.get("wifi_start_json"))

        duration_raw = fields.get("duration_sec", "")
        try:
            duration_sec = int(duration_raw) if str(duration_raw).strip() != "" else None
        except Exception:
            duration_sec = None

        reverse_raw = fields.get("reverse", "")
        reverse = None
        if str(reverse_raw).strip() != "":
            reverse = str(reverse_raw).strip() in ("1", "true", "True")        

        item = {
            "scanner": fields.get("scanner", ""),
            "session_id": fields.get("session_id", ""),
            "action": fields.get("action", ""),
            "status": fields.get("status", ""),
            "completion_time": fields.get("completion_time", ""),
            "detail": fields.get("detail", ""),
        }

        if duration_sec is not None:
            item["duration_sec"] = duration_sec

        _attach_traffic_origin(item, fields)

        if reverse is not None:
            item["reverse"] = reverse

        if protocol:
            item["protocol"] = protocol

        if ac:
            item["ac"] = ac

        if bitrate:
            item["bitrate"] = bitrate

        if packet_size is not None:
            item["packet_size"] = packet_size

        if parallel is not None:
            item["parallel"] = parallel

        if wifi_start is not None:
            item["wifi_start"] = wifi_start
            
        out.append(item)
        ids.append(xid)

    return out, ids


def _northbound_lab_id() -> str:
    return str(getattr(config, "NMS_NAME", config.NMS_ID) or config.NMS_ID)


def _int_or_default(v: Any, default: int = 0) -> int:
    try:
        s = str(v or "").strip()
        return int(s) if s != "" else int(default)
    except Exception:
        return int(default)


def _bool_from_redis(v: Any) -> bool:
    return str(v or "").strip().lower() in {"1", "true", "yes", "on"}


def _empty_experiment_snapshot(
    *,
    state: str = "idle",
    next_scheduled_at: Optional[str] = None,
    idle_duration_sec: int = 0,
) -> Dict[str, Any]:
    return {
        "state": state,
        "experiment_id": None,
        "session_id": None,
        "lab_id": _northbound_lab_id(),
        "registered_at": None,
        "start_at": None,
        "end_at": None,
        "command_count": 0,
        "replace_existing": False,
        "elapsed_sec": 0,
        "remaining_sec": 0,
        "next_scheduled_at": next_scheduled_at,
        "idle_duration_sec": max(0, int(idle_duration_sec)),
    }


def _experiment_record_from_stream_row(stream_id: str, fields: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    start_at_s = str(fields.get("start_at") or "").strip()
    end_at_s = str(fields.get("end_at") or "").strip()

    # Backward compatibility for old debug records only. New CSV registration
    # writes start_at/end_at.
    if not start_at_s:
        start_at_s = str(fields.get("t0") or "").strip()
    if not end_at_s:
        end_at_s = str(fields.get("last_execute_at") or "").strip()

    if not start_at_s or not end_at_s:
        return None

    try:
        start_dt = utility.parse_local_dt(start_at_s)
        end_dt = utility.parse_local_dt(end_at_s)
    except Exception:
        return None

    guard_sec = _int_or_default(fields.get("guard_sec"), 3600)
    wrapup_sec = _int_or_default(
        getattr(config, "NORTHBOUND_EXPERIMENT_WRAPUP_SEC", guard_sec),
        guard_sec,
    )
    wrapup_until_dt = end_dt + timedelta(seconds=wrapup_sec)

    experiment_id = str(fields.get("experiment_id") or fields.get("scenario_name") or "").strip() or None
    session_id = str(fields.get("session_id") or "").strip() or None
    lab_id = str(fields.get("lab_id") or _northbound_lab_id()).strip() or _northbound_lab_id()

    return {
        "state": str(fields.get("state") or "registered").strip() or "registered",
        "experiment_id": experiment_id,
        "session_id": session_id,
        "lab_id": lab_id,
        "registered_at": str(fields.get("registered_at") or "").strip() or None,
        "start_at": start_at_s,
        "end_at": end_at_s,
        # Internal only. Do not expose scheduling guard/wrap-up durations in
        # northbound payloads; NMS resolves attribution before sending.
        "_guard_sec": guard_sec,
        "_wrapup_sec": wrapup_sec,
        "_wrapup_until_s": wrapup_until_dt.strftime(config.TIME_FMT),
        "command_count": _int_or_default(fields.get("command_count") or fields.get("item_count"), 0),
        "replace_existing": _bool_from_redis(fields.get("replace_existing")),
        "_start_dt": start_dt,
        "_end_dt": end_dt,
        "_wrapup_until_dt": wrapup_until_dt,
    }


def _public_experiment_snapshot(
    record: Dict[str, Any],
    *,
    state: str,
    now_dt,
    next_scheduled_at: Optional[str] = None,
    idle_duration_sec: int = 0,
) -> Dict[str, Any]:
    start_dt = record["_start_dt"]
    end_dt = record["_end_dt"]
    wrapup_until_dt = record["_wrapup_until_dt"]

    if state == "scheduled":
        elapsed_sec = 0
        remaining_sec = max(0, int((start_dt - now_dt).total_seconds()))
    elif state == "running":
        elapsed_sec = max(0, int((now_dt - start_dt).total_seconds()))
        remaining_sec = max(0, int((end_dt - now_dt).total_seconds()))
    elif state == "wrapping_up":
        elapsed_sec = max(0, int((now_dt - start_dt).total_seconds()))
        remaining_sec = max(0, int((wrapup_until_dt - now_dt).total_seconds()))
    else:
        elapsed_sec = 0
        remaining_sec = 0

    return {
        "state": state,
        **({"mobility_stops": record["mobility_stops"]} if record.get("mobility_stops") else {}),
        "experiment_id": record.get("experiment_id"),
        "session_id": record.get("session_id"),
        "lab_id": record.get("lab_id") or _northbound_lab_id(),
        "registered_at": record.get("registered_at"),
        "start_at": record.get("start_at"),
        "end_at": record.get("end_at"),
        "command_count": int(record.get("command_count") or 0),
        "replace_existing": bool(record.get("replace_existing")),
        "elapsed_sec": elapsed_sec,
        "remaining_sec": remaining_sec,
        "next_scheduled_at": next_scheduled_at,
        "idle_duration_sec": max(0, int(idle_duration_sec)),
    }


def _build_experiment_snapshot(mobility_stops=None) -> Dict[str, Any]:
    """
    Build the experiment section used by both northbound reports.

    State rules:
    - running:     start_at <= now <= end_at
    - wrapping_up: end_at < now <= end_at + NORTHBOUND_EXPERIMENT_WRAPUP_SEC
                  NMS uses this internal window to keep reports associated with
                  the previous experiment long enough to flush late data. The
                  timing policy itself is not sent to the web server.
    - scheduled:   nearest future experiment
    - idle:        no current/guard/future experiment
    """
    from tools.preparation.nms_preparation_runtime import current_snapshot
    preparation = current_snapshot(mobility_stops)
    if preparation is not None:
        return preparation
    try:
        rows = config.r.xrange(config.KEY_EXPERIMENT_REGISTRY, count=200)
    except Exception:
        return _empty_experiment_snapshot(state="unknown")

    if not rows:
        return _empty_experiment_snapshot(state="idle")

    now_dt = utility.parse_local_dt(utility.local_ts())

    running = None
    wrapping = None
    future = None
    past_latest = None

    for xid, fields in rows:
        rec = _experiment_record_from_stream_row(xid, fields)
        if rec is None:
            continue

        state = str(rec.get("state") or "").strip().lower()
        if state in {"cancelled", "canceled", "deleted"}:
            continue

        if mobility_stops and rec.get("registered_at"):
            rec["mobility_stops"] = [
                {"robot_id": robot_id, "reason": reason, "experiment_id": rec.get("experiment_id")}
                for robot_id, updated_at, reason in mobility_stops
                if updated_at >= rec["registered_at"]
            ]
        start_dt = rec["_start_dt"]
        end_dt = rec["_end_dt"]
        wrapup_until_dt = rec["_wrapup_until_dt"]

        if start_dt <= now_dt <= end_dt:
            if running is None or start_dt > running["_start_dt"]:
                running = rec
            continue

        if end_dt < now_dt <= wrapup_until_dt:
            if wrapping is None or end_dt > wrapping["_end_dt"]:
                wrapping = rec
            continue

        if now_dt < start_dt:
            if future is None or start_dt < future["_start_dt"]:
                future = rec
            continue

        if now_dt > wrapup_until_dt:
            if past_latest is None or wrapup_until_dt > past_latest["_wrapup_until_dt"]:
                past_latest = rec

    if running is not None:
        return _public_experiment_snapshot(running, state="running", now_dt=now_dt)

    if wrapping is not None:
        return _public_experiment_snapshot(wrapping, state="wrapping_up", now_dt=now_dt)

    if future is not None:
        return _public_experiment_snapshot(
            future,
            state="scheduled",
            now_dt=now_dt,
            next_scheduled_at=future.get("start_at"),
        )

    if past_latest is not None:
        idle_duration_sec = int((now_dt - past_latest["_wrapup_until_dt"]).total_seconds())
        # Past-run diagnostics belong in History, not the current idle banner.
        return _empty_experiment_snapshot(state="idle", idle_duration_sec=idle_duration_sec)

    return _empty_experiment_snapshot(state="idle")



def _reported_experiment_stop_state() -> Optional[Dict[str, Any]]:
    # Missing/invalid data must not be reported as a confirmed false flag.
    try:
        state = json.loads(config.r.get(KEY_STOP) or "null")
    except Exception:
        return None
    if not isinstance(state, dict) or type(state.get("stop")) is not bool:
        return None
    return {
        "stop": state["stop"],
        "reason": state.get("reason") if isinstance(state.get("reason"), str) else "",
        "updated_at": state.get("updated_at") if isinstance(state.get("updated_at"), str) else "",
    }


def _build_status_snapshot(traffic_events: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    scanners = sorted(list(config.r.smembers(config.KEY_REGISTRY)))
    mobility_stops = []
    robot_states: List[Dict[str, Any]] = []
    ap_states: List[Dict[str, Any]] = []

    for rid in scanners:
        meta = config.r.hgetall(config.key_scanner_meta(rid)) or {}
        last_seen = meta.get("last_seen", "")
        device_type = (meta.get("device_type") or "robot").strip().lower()

        if device_type == "ap":
            try:
                ssids = json.loads(meta.get("ssids_json", "[]") or "[]")
                if not isinstance(ssids, list):
                    ssids = []
            except Exception:
                ssids = []

            try:
                interfaces = json.loads(meta.get("interfaces_json", "[]") or "[]")
                if not isinstance(interfaces, list):
                    interfaces = []
            except Exception:
                interfaces = []

            try:
                associations = json.loads(meta.get("associations_json", "[]") or "[]")
                if not isinstance(associations, list):
                    associations = []
            except Exception:
                associations = []

            channel_val = meta.get("channel", "")
            antenna_val = meta.get("antenna_count", "")
            ap_state = _freshness_state(last_seen, config.AP_STALE_TIMEOUT_SEC)

            ap_alias = (meta.get("ap_alias") or "").strip()
            # Old metadata may belong to another site. Keep offline residents'
            # locations, but do not publish nonresident coordinates on this map.
            ap_location = _load_ap_location_from_meta(
                meta if config.is_site_resident(rid) else {}
            )
            
            ap_states.append({
                "ap_id": ap_alias or rid,
                "ap_real_id": rid,
                "alias": ap_alias or "",
                "location": ap_location,
                "state": ap_state,
                "last_seen": last_seen,
                "mac": meta.get("mac", ""),
                "ip": meta.get("ip", ""),
                "ssids": ssids,
                "band": meta.get("band", ""),
                "channel": int(channel_val) if str(channel_val).isdigit() else None,
                "antenna_count": int(antenna_val) if str(antenna_val).isdigit() else None,
                "interfaces": interfaces,
                "associations": associations,
                "device_name": meta.get("device_name", ""),
                "traffic_enabled": meta.get("traffic_enabled", ""),
                "backhaul_mac": meta.get("backhaul_mac", ""),
                "wireless_macs": _optional_json_dict(meta.get("wireless_macs_json")) ,
                "detail": "",
            })

        else:
            av_streaming = meta.get("av_streaming", "")
            if av_streaming == "1":
                stream_state = "on"
            elif av_streaming == "0":
                stream_state = "off"
            else:
                stream_state = "unknown"

            wifi_status = _json_dict_or_empty(meta.get("wifi_status_json", ""))
            scan_status = _json_dict_or_empty(meta.get("scan_status_json", ""))
            voice_status = _json_dict_or_empty(meta.get("voice_status_json", ""))

            state, updated_at, reason, stop_experiment = config.r.hmget(
                key_state(rid), ["state", "state_updated_at", "stop_reason", "stop_experiment"]
            )
            # Registration without mobility intentionally uses s7stopped with
            # stop_experiment=false. It is not an experiment failure.
            if (state == "s7stopped" and updated_at
                    and str(stop_experiment or "").lower() == "true"
                    and config.is_site_resident(rid)):
                mobility_stops.append((rid, updated_at, reason or "-"))

            robot_location = _reported_robot_location(rid, meta)

            robot_states.append({
                "robot_id": rid,
                "status_timing": _optional_json_dict(meta.get("status_timing_json")),
                "last_seen": last_seen,
                "mode": "unknown",
                "stream_state": stream_state,
                "stream_path": rid,
                "location": robot_location,
                "wifi_status": wifi_status,
                "wifi_interfaces": _json_dict_or_empty(meta.get("wifi_interfaces_json", "")),
                "scan_status": scan_status,
                "voice_status": voice_status,
                "last_status_report": meta.get("last_status_report", ""),
                "detail": meta.get("av_detail", "")[:200],
            })

    if traffic_events is None:
        traffic_events = []

    snapshot = {
        "nms_location": dict(config.NMS_LOCATION),
        "schema_version": 2,
        "report_type": "nms_status",
        "nms_id": config.NMS_ID,
        "lab_id": _northbound_lab_id(),
        "time_local": utility.local_ts(),
        "time_format": config.TIME_FMT,
        "experiment": _build_experiment_snapshot(mobility_stops),
        "nms_status": {
            "experiment_stop_state": _reported_experiment_stop_state(),
            "online": True,
            "detail": "",
            "uplink_queue_total": 0,
            "command_queue_total": 0,
            "last_uplink_ok": True,
            "last_uplink_time": None,
        },
        "aps": ap_states,
        "robots": robot_states,
        "traffic_events": traffic_events,
    }

    from tools.battery.nms_battery_report import attach_battery_estimates
    attach_battery_estimates(snapshot)
    return snapshot


def _post_report_status(snapshot: Dict[str, Any]) -> Tuple[bool, str, List[Dict[str, Any]]]:
    snapshot = startup_identity.attach(snapshot)
    _stamp_forward(snapshot)
    try:
        config.r.set(config.KEY_NB_LAST_STATUS_PAYLOAD, json.dumps(snapshot, ensure_ascii=False),
                     ex=config.NB_DEBUG_TTL_SEC)
    except Exception:
        pass

    try:
        headers = _web_headers().copy()
        sent = time.time()
        headers["X-NMS-Send-Epoch"] = str(sent)
        slot = _forward_slot.get()
        if slot is not None:
            slot.setdefault("first_send_epoch", sent)
        resp = requests.post(
            config.WEB_NMS_STATUS_URL,
            json=snapshot,
            headers=headers,
            timeout=10,
            verify=getattr(config, "WEB_VERIFY_TLS", True),
        )
        resp.raise_for_status()
        j = resp.json()
        if isinstance(j, dict) and j.get("status") == "ok":
            startup_identity.acknowledge(j)
            cmds = j.get("commands") or []
            if not isinstance(cmds, list):
                cmds = []
            return True, "ok", cmds
        return False, f"web returned {j}", []
    except Exception as e:
        return False, f"post failed: {e}", []


def _apply_web_cmds_as_intents(cmds: List[Dict[str, Any]]) -> Tuple[int, int, int]:
    """
    Convert web cmds -> desired intents.
    Returns (intent_updates, enqueued_to_pi, skipped_as_noop)
    """
    intent_updates = 0
    enq = 0
    noop = 0
    now = utility.local_ts()

    for c in (cmds or []):
        target = str(c.get("target") or "").strip()
        action = str(c.get("action") or "").strip()
        category = str(c.get("category") or "").strip() or "av"

        if not target or not action:
            noop += 1
            continue

        if not config.r.hexists(config.KEY_WHITELIST_SCANNER_META, target):
            noop += 1
            continue

        if action == "av.stream.start":
            desired = "on"
        elif action == "av.stream.stop":
            desired = "off"
        else:
            noop += 1
            continue

        try:
            config.r.hset(config.KEY_INTENT_VIDEO, target, desired)
            config.r.hset(config.KEY_INTENT_VIDEO_TS, target, now)
            intent_updates += 1
        except Exception:
            pass

        applied = (config.r.hget(config.KEY_APPLIED_VIDEO, target) or "").strip()
        if not applied:
            meta = config.r.hgetall(config.key_scanner_meta(target)) or {}
            if meta.get("av_streaming") == "1":
                applied = "on"
            elif meta.get("av_streaming") == "0":
                applied = "off"

        if applied == desired:
            noop += 1
            continue

        cmd_fields = {
            "category": category,
            "action": action,
            "execute_at": now,
            "created_at": now,
            "args_json": json.dumps({"camera_role": "front"}, ensure_ascii=False),
            "web_cmd_id": str(c.get("cmd_id") or ""),
        }
        config.r.xadd(config.key_cmd_stream(target), cmd_fields, maxlen=5000, approximate=True)
        enq += 1

    return intent_updates, enq, noop


def _current_wifi_bssid() -> Optional[str]:
    if os.name != "nt":
        return None
    try:
        result = subprocess.run(
            ["netsh", "wlan", "show", "interfaces"], capture_output=True,
            check=True, timeout=2, creationflags=subprocess.CREATE_NO_WINDOW,
        )
    except (OSError, subprocess.SubprocessError):
        return None

    # Match only the BSSID field; localized headings need no decoding.
    match = re.search(
        rb"^[ \t]*(?:AP[ \t]+)?BSSID[ \t]*:[ \t]*((?:[0-9a-f]{2}:){5}[0-9a-f]{2})[ \t]*\r?$",
        result.stdout, re.I | re.M,
    )
    return match.group(1).decode("ascii").lower() if match else None


def _northbound_status_once(wifi_bssid: Optional[str] = None) -> Dict[str, Any]:
    traffic_events: List[Dict[str, Any]] = []
    traffic_event_ids: List[str] = []

    try:
        traffic_events, traffic_event_ids = _collect_traffic_events()
    except Exception:
        traffic_events, traffic_event_ids = [], []

    snap = _build_status_snapshot(traffic_events=traffic_events)
    batch = None
    try:
        from tools.movement_evidence import attach
        batch = attach(config, snap)
    except Exception:
        logging.exception("Movement evidence retained")

    if wifi_bssid:
        snap["nms_status"]["assoc_bssid"] = wifi_bssid

    ok = False
    detail = ""
    cmds: List[Dict[str, Any]] = []

    try:
        ok, detail, cmds = _post_report_status(snap)
    except Exception as e:
        ok = False
        detail = f"post_status exception: {e}"
        cmds = []

    if ok and batch:
        try:
            config.r.hdel(batch[0], *batch[1])
        except Exception:
            logging.exception("Movement evidence may be redelivered")

    if ok and traffic_event_ids:
        try:
            config.r.xdel(config.KEY_TRAFFIC_EVENT_STREAM, *traffic_event_ids)
        except Exception:
            pass

    now = utility.local_ts()

    try:
        config.r.set(config.KEY_NB_LAST_CMDS, json.dumps(cmds, ensure_ascii=False))
    except Exception:
        pass

    intent_updates = 0
    enq = 0
    noop = 0
    err = 0

    try:
        intent_updates, enq, noop = _apply_web_cmds_as_intents(cmds)
    except Exception:
        err += 1

    try:
        config.r.set(
            config.KEY_NB_LAST_STATUS,
            f"{now} ok={ok} cmds={len(cmds)} intent={intent_updates} enq={enq} noop={noop} err={err} detail={(detail or '')[:120]}"
        )
    except Exception:
        pass

    return {
        "ok": ok,
        "detail": detail,
        "time": now,
        "commands_count": len(cmds),
        "intent_updates": intent_updates,
        "enq": enq,
        "noop": noop,
        "err": err,
    }


# The slot is a forwarding opportunity, never the observation timestamp.
_forward_slot = ContextVar("forward_slot", default=None)


def _stamp_forward(payload):
    slot = _forward_slot.get()
    if slot is not None:
        payload["forward_timing"] = {**slot, "generated_epoch": time.time()}


def _run_forward(kind, period, offset, target, skipped, callback):
    slot = dict(time_basis="epoch_seconds", kind=kind, period_sec=period,
                boundary_epoch=target-offset, scheduled_epoch=target,
                started_epoch=time.time(), skipped_slots=skipped)
    token = _forward_slot.set(slot)
    start = time.monotonic()
    try:
        result = callback()
        slot["ok"] = (result.get("ok", result.get("status") == "ok")
                      and not result.get("ap_upload_errors")
                      and not result.get("ap_upload_oversized"))
    except Exception:
        slot["ok"] = False
        logging.exception("Northbound %s failed", kind)
    finally:
        _forward_slot.reset(token)
        slot.update(completed_epoch=time.time(), elapsed_sec=time.monotonic()-start)
        try:
            config.r.set(f"{config.KEY_PREFIX}nb:timing:{kind}", json.dumps(slot),
                         ex=config.NB_DEBUG_TTL_SEC)
        except Exception:
            logging.exception("Cannot record northbound %s timing", kind)


async def _forward_loop(kind, period, offset, callback):
    # Recheck wall time after bounded waits. Never repeat a slot on clock rollback.
    target = (int((time.time()-offset)//period)+1)*period + offset
    previous = target-period
    while True:
        now = time.time()
        if now < target:
            await asyncio.sleep(min(1.0, target-now))
            continue
        target += int((now-target)//period)*period
        skipped = (target-previous)//period - 1
        await asyncio.to_thread(_run_forward, kind, period, offset, target, skipped, callback)
        previous = target
        # A slow POST must not trigger a burst of catch-up snapshots.
        target = max(previous+period, (int((time.time()-offset)//period)+1)*period+offset)


async def _northbound_loop():
    await _forward_loop("minute", config.NORTHBOUND_UPLOAD_EVERY_SEC, 5,
                        _northbound_upload_once)


async def _status_loop():
    await _forward_loop("status", config.STATUS_EVERY_SEC, 2,
                        lambda: _northbound_status_once(_current_wifi_bssid()))


def _freshness_state(last_seen: str, timeout_sec: int) -> str:
    if not str(last_seen or "").strip():
        return "offline"

    try:
        last_dt = utility.parse_local_dt(last_seen)
        now_dt = utility.parse_local_dt(utility.local_ts())
    except Exception:
        return "offline"

    age = (now_dt - last_dt).total_seconds()
    if age <= timeout_sec:
        return "active"
    return "stale"


def _float_or_none(v: Any):
    try:
        s = str(v or "").strip()
        if s == "":
            return None
        return float(s)
    except Exception:
        return None
    

def _json_dict_or_empty(text: str) -> Dict[str, Any]:
    try:
        obj = json.loads(text or "{}")
        return obj if isinstance(obj, dict) else {}
    except Exception:
        return {}
    

def _load_ap_location_from_meta(meta: Dict[str, Any]) -> Dict[str, Any]:
    loc = _json_dict_or_empty(meta.get("location_json", ""))

    try:
        x = loc.get("x")
        y = loc.get("y")

        if x is None or y is None:
            raise ValueError("missing x/y")

        return {
            "mode": loc.get("mode") or "fixed",
            "x": float(x),
            "y": float(y),
            "z": _float_or_none(loc.get("z")),
            "source": loc.get("source", ""),
            "updated_at": loc.get("updated_at", ""),
        }
    except Exception:
        return {
            "mode": "unknown",
            "x": None,
            "y": None,
            "z": None,
            "source": "",
            "updated_at": "",
        }
    

def _reported_robot_location(scanner: str, meta: Dict[str, Any]) -> Dict[str, Any]:
    """Fixed metadata is presentation-only at sites without mobility."""
    if not config.is_site_resident(scanner):
        return {"mode": "unknown", "x": None, "y": None, "heading_deg": None}
    if not config.site_location_required():
        import math

        loc = _json_dict_or_empty(meta.get("location_json", ""))
        try:
            x, y = float(loc["x"]), float(loc["y"])
            if not math.isfinite(x) or not math.isfinite(y):
                raise ValueError("non-finite location")
            # A missing/invalid heading must not hide an otherwise valid position.
            try:
                heading = float(loc["heading_deg"])
                heading = heading % 360 if math.isfinite(heading) else None
            except (KeyError, TypeError, ValueError, OverflowError):
                heading = None
            return {"mode": "fixed", "x": x, "y": y, "heading_deg": heading}
        except (KeyError, TypeError, ValueError, OverflowError):
            return {"mode": "unknown", "x": None, "y": None, "heading_deg": None}

    true_loc = _load_true_location(scanner)

    if true_loc.get("location_ok"):
        robot_location = {
            "mode": "estimated",
            "x": float(true_loc.get("x_m", 0.0)),
            "y": float(true_loc.get("y_m", 0.0)),
            "heading_deg": float(true_loc.get("heading_deg", 0.0)),
        }
    else:
        robot_location = {
            "mode": "unknown",
            "x": None,
            "y": None,
            "heading_deg": None,
        }

    return robot_location


def _load_true_location(scanner: str) -> Dict[str, Any]:
    try:
        pose = config.r.hgetall(key_pose(scanner)) or {}
        raw = pose.get("true_location_json", "") or ""
        obj = json.loads(raw) if raw else {}
        if isinstance(obj, dict):
            return obj
    except Exception:
        pass
    return {}


@router.get("/northbound/_list_experiment", tags=["5 Northbound"])
def list_experiments(limit: int = 50) -> Dict[str, Any]:
    """
    List registered experiments from Redis stream.

    Returns newest first.
    """
    rows = config.r.xrevrange(config.KEY_EXPERIMENT_REGISTRY, count=limit)

    items: List[Dict[str, Any]] = []

    for xid, fields in rows:
        rec = _experiment_record_from_stream_row(xid, fields)
        if rec is None:
            item = {
                "raw": dict(fields),
                "time_format": config.TIME_FMT,
            }
        else:
            item = {
                "experiment_id": rec.get("experiment_id"),
                "session_id": rec.get("session_id"),
                "lab_id": rec.get("lab_id"),
                "registered_at": rec.get("registered_at"),
                "start_at": rec.get("start_at"),
                "end_at": rec.get("end_at"),
                "command_count": rec.get("command_count"),
                "replace_existing": rec.get("replace_existing"),
                "state": rec.get("state"),
                "time_format": config.TIME_FMT,
            }
        items.append(item)

    return {
        "status": "ok",
        "count": len(items),
        "experiments": items,
    }
