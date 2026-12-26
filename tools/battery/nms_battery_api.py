"""Optional operator battery inputs. No command queues or robot calls."""
import json
import logging
from typing import Annotated, List, Tuple
from fastapi import APIRouter, Body, HTTPException
from pydantic import Field, StrictBool, StrictStr

from tools.battery.nms_battery import BatteryStore, _percent, _profile

router = APIRouter()
logger = logging.getLogger(__name__)


def battery_store():
    return BatteryStore()


def registration_inputs(raw, profile, participants):
    """Validate all optional inputs before experiment registration mutates state."""
    try:
        _profile(profile)

        def unique_object(pairs):
            result = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError("Duplicate battery robot ID: " + key)
                result[key] = value
            return result

        values = {} if raw is None or not raw.strip() else json.loads(raw, object_pairs_hook=unique_object)
        if not isinstance(values, dict):
            raise ValueError("initial_battery_percentages must be a JSON object")
        resolved = {}
        for name, value in values.items():
            alias = name.strip().lower()
            matches = [robot for robot in participants
                       if alias in {robot.lower(), robot.lower().removeprefix("twin-scout-")}]
            if len(matches) != 1:
                raise ValueError("Battery robot is not an unambiguous initial-roster participant: " + name)
            robot = matches[0]
            if robot in resolved:
                raise ValueError("Duplicate battery reading for " + robot)
            resolved[robot] = _percent(value)
        return resolved
    except (TypeError, ValueError) as exc:
        raise HTTPException(422, str(exc)) from exc


def initialize_registration(uid, participants, percentages, profile, now):
    """Caller holds lifecycle_lock and ACTIVITY, before activating registration.

    No existing experiment is active here. If later registration work fails, this
    unused UID cannot expose or accept readings: all access checks the registry.
    """
    try:
        battery_store().begin(uid, participants, percentages, profile=profile, now=now)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        logger.exception("Unable to initialize NMS battery storage")
        raise HTTPException(500, "Unable to initialize robot_battery.json; experiment not activated") from exc


BatteryReading = Tuple[StrictStr, Annotated[float, Field(ge=0, le=100, strict=True, allow_inf_nan=False)], StrictBool]


def current_registration(config, utility, now):
    """Require one live registry entry, not merely a leftover JSON baseline."""
    def text(value):
        return value.decode("utf-8") if isinstance(value, bytes) else str(value)

    rows = config.r.xrange(config.KEY_EXPERIMENT_REGISTRY, min="-", max="+")
    terminal = {"completed", "finalized", "deleted", "cancelled", "canceled", "failed", "stopped"}
    live = []
    for _, raw in rows:
        fields = {text(k): text(v) for k, v in raw.items()}
        if fields.get("state", "").strip().lower() not in terminal:
            live.append(fields)
    if len(live) != 1 or not live[0].get("registration_uid"):
        raise HTTPException(409, "Battery update requires exactly one current experiment")
    fields = live[0]
    state = fields.get("state", "").strip().lower()
    if state not in {"preparing", "registered", "scheduled", "running"}:
        raise HTTPException(409, "Experiment is not preparing or running")
    if state != "preparing":
        try:
            end = utility.parse_local_dt(fields["end_at"])
        except (KeyError, ValueError, TypeError) as exc:
            raise HTTPException(409, "Experiment has no valid end time") from exc
        if utility.parse_local_dt(now) > end:
            raise HTTPException(409, "Experiment has already reached its end time")
    return fields


@router.post("/battery/update", tags=["4 Commands (Polling)"])
def update_battery(body: Annotated[List[BatteryReading], Body(
        min_length=1,
        description="Current experiment: list of [robot, actual percentage, reset baseline]. Short names or full roster IDs are accepted.",
        examples=[[["alpha", 46, False], ["bravo", 35, False],
                   ["charlie", 43, False], ["delta", 44, False]]])]):
    """Update several robots atomically in the current experiment; no ID input."""
    import config
    import utility
    from tools.experiment_completion.nms_experiment_completion import lifecycle_lock
    from tools.preparation.nms_preparation_gate import ACTIVITY, active

    lock = lifecycle_lock()
    if not lock.acquire(blocking=False):
        raise HTTPException(409, "Experiment lifecycle is busy; retry the battery update")
    try:
        with ACTIVITY:
            now = utility.local_ts()
            fields = current_registration(config, utility, now)
            uid = fields["registration_uid"]
            doc = active()
            if doc and (doc.get("runtime", {}).get("cancel_requested") or doc.get("locally_closed")):
                raise HTTPException(409, "Experiment cleanup is in progress")
            try:
                store = battery_store()
                result = store.update_many(uid, body, now=now)
            except (ValueError, KeyError, TypeError) as exc:
                raise HTTPException(422, str(exc)) from exc
            except OSError as exc:
                logger.exception("Unable to save NMS battery reading")
                raise HTTPException(500, "Unable to save robot_battery.json") from exc
            return {"status": "ok", "experiment_id": fields.get("experiment_id"),
                    "session_id": fields.get("session_id"), **result}
    finally:
        if lock.owned():
            lock.release()


def record_end(uid, stamp, reason, robots=None):
    """Optional bookkeeping must never prevent cleanup or robot shutdown."""
    try:
        from tools.maintenance.mobility_history import record_end as save_workload
        save_workload(uid, stamp, reason, robots)
    except Exception:
        logger.exception("Could not record mechanical workload cutoff for %s", uid)
    try:
        battery_store().mark_end(uid, stamp, reason, robots)
    except Exception:
        logger.exception("Could not record battery cutoff for %s", uid)


@router.get("/battery/pending", tags=["4 Commands (Polling)"])
def pending_battery():
    """Check the last registration and individual cutoffs before charging or reuse."""
    return battery_store().pending()


@router.post("/battery/finish", tags=["4 Commands (Polling)"])
def finish_battery(registration_uid: str,
                   percentages: Annotated[dict[str, Annotated[float, Field(strict=True, ge=0, le=100)]], Body(examples=[{"alpha": 40, "echo": 25}])],
                   measured_at: Annotated[str | None, Body()] = None,
                   cutoff_overrides: Annotated[dict[str, str] | None, Body()] = None):
    """Confirm actual levels before charging. Override stop times if Pi power continued.
    Local YYYY-MM-DD-HH:MM:SS. measured_at defaults to now. Override with "running" if still on.
    Unknown standby drain skips learning but saves the reading until registration.
    """
    try:
        return battery_store().finish(registration_uid, percentages, cutoff_overrides, measured_at=measured_at)
    except (ValueError, TypeError, KeyError) as exc:
        raise HTTPException(422, str(exc)) from exc
