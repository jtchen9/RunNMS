"""Optional estimates frozen at the NMS status snapshot's local timestamp."""
import logging
from tools.battery.nms_battery import BatteryStore, _time

logger = logging.getLogger(__name__)


def attach_battery_estimates(snapshot, store=None):
    """Missing/old contexts or unreadable battery storage cannot block reporting."""
    experiment = snapshot.get("experiment") or {}
    uid = experiment.get("registration_uid")
    if not uid or experiment.get("state") not in {"preparing", "registered", "scheduled", "running"}:
        return
    try:
        now = snapshot["time_local"]
        if experiment.get("end_at") and _time(now)[1] > _time(experiment["end_at"])[1]:
            return
        robots = snapshot.get("robots") or []
        estimates = (store or BatteryStore()).estimates(uid, [r["robot_id"] for r in robots], now=now)
        for robot in robots:
            estimate = estimates.get(robot["robot_id"])
            if estimate is not None:
                robot["battery"] = estimate
    except (OSError, ValueError, KeyError, TypeError) as exc:
        logger.warning("Battery estimate omitted from status report: %s", exc)
