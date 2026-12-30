"""NMS-owned battery estimates; no robot, Redis, API or service side effects.

Times use the existing NMS local-time format. The caller supplies the active
registration UID, so a previous experiment's reading cannot appear in a new one.
The JSON is created on first write, never on import or an estimate-only read.
All writers must use this store within the NMS process (one application worker).
"""
from __future__ import annotations

import json
import math
import os
import tempfile
import threading
from datetime import datetime
from pathlib import Path

TIME_FMT = "%Y-%m-%d-%H:%M:%S"
DEFAULT_PATH = Path(__file__).resolve().with_name("robot_battery.json")
DEFAULT_RATES = {"heavy": 100.0 / 16.0, "light": 100.0 / 21.0}
MIN_RATE_DROP_PERCENT = 5.0  # Percentage points, accumulated across readings.
_LOCK = threading.RLock()


def _number(value, name):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    if not math.isfinite(value):
        raise ValueError(f"{name} must be a finite number")
    return float(value)


def _percent(value):
    value = _number(value, "percentage")
    if not 0 <= value <= 100:
        raise ValueError("percentage must be between 0 and 100")
    return value


def _name(value, label):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} is required")
    return value.strip()


def _time(value):
    if value is None:
        value = datetime.now().strftime(TIME_FMT)
    if not isinstance(value, str):
        raise ValueError(f"time must use {TIME_FMT}")
    parsed = datetime.strptime(value, TIME_FMT)
    if parsed.strftime(TIME_FMT) != value:
        raise ValueError(f"time must use {TIME_FMT}")
    return value, parsed


def _profile(value):
    if value not in DEFAULT_RATES:
        raise ValueError("profile must be heavy or light")
    return value


class BatteryStore:
    def __init__(self, path=DEFAULT_PATH):
        self.path = Path(path)

    def _read(self):
        if not self.path.exists():
            return {"schema_version": 1, "rates": {}, "active": None,
                    "standby_rates": {}, "rate_history": {},
                    "manual_notes": {"small_batteries": {}, "large_batteries": {}}}
        # A damaged file must not silently erase previous readings/rates.
        with self.path.open(encoding="utf-8") as stream:
            data = json.load(stream)
        if not isinstance(data, dict) or data.get("schema_version") != 1:
            raise ValueError("Unsupported battery JSON schema")
        rates = data.get("rates")
        if not isinstance(rates, dict):
            raise ValueError("Invalid battery rates")
        for robot, profiles in rates.items():
            _name(robot, "robot")
            if not isinstance(profiles, dict):
                raise ValueError("Invalid battery rate profiles")
            for profile, rate in profiles.items():
                _profile(profile)
                if _number(rate, "rate") <= 0:
                    raise ValueError("Battery rate must be positive")
        active = data.get("active")
        if active is not None:
            if not isinstance(active, dict):
                raise ValueError("Invalid active battery context")
            _name(active.get("registration_uid"), "registration_uid")
            _profile(active.get("profile"))
            _, registered = _time(active["registered_at"])
            participants = active["participants"]
            if not isinstance(participants, list) or not participants:
                raise ValueError("Invalid battery participants")
            if len(set(participants)) != len(participants):
                raise ValueError("Duplicate battery participants")
            for robot in participants:
                _name(robot, "robot")
            if not isinstance(active["readings"], dict):
                raise ValueError("Invalid battery readings")
            for robot, reading in active["readings"].items():
                if robot not in participants:
                    raise ValueError("Reading for nonparticipant")
                _percent(reading["percent"])
                if _time(reading["measured_at"])[1] < registered:
                    raise ValueError("Reading predates registration")
                anchor = reading.get("rate_anchor", reading)
                _percent(anchor["percent"])
                anchor_time = _time(anchor["measured_at"])[1]
                if not registered <= anchor_time <= _time(reading["measured_at"])[1]:
                    raise ValueError("Invalid battery rate baseline time")
                if anchor["percent"] < reading["percent"]:
                    raise ValueError("Rate baseline is below latest reading")
        return data

    def _write(self, data):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", newline="\n",
                    dir=self.path.parent, prefix=self.path.name + ".", suffix=".tmp",
                    delete=False) as stream:
                temporary = stream.name
                json.dump(data, stream, indent=2, ensure_ascii=False, allow_nan=False)
                stream.write("\n")
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self.path)
        finally:
            if temporary and os.path.exists(temporary):
                os.unlink(temporary)

    def begin(self, registration_uid, participants, initial_percentages=None,
              *, profile="heavy", now=None):
        """Start a new baseline set, retaining learned per-robot/profile rates.

        Called once after registration is accepted, not on preparation retries.
        Missing initial percentages remain absent until an update is submitted.
        """
        uid = _name(registration_uid, "registration_uid")
        profile = _profile(profile)
        stamp, _ = _time(now)
        if not isinstance(participants, (list, tuple, set)) or not participants:
            raise ValueError("participants must be a nonempty collection")
        robots = sorted({_name(r, "robot") for r in participants})
        initial = {} if initial_percentages is None else initial_percentages
        if not isinstance(initial, dict) or set(initial) - set(robots):
            raise ValueError("Initial percentages must map participating robot IDs to numbers")
        readings = {r: {"percent": _percent(p), "measured_at": stamp}
                    for r, p in initial.items()}
        with _LOCK:
            data = self._read()
            if (data["active"] or {}).get("registration_uid") == uid:
                raise ValueError("Battery registration already initialized")
            # Initial estimate from Foxtrot, in percentage points per hour.
            for robot in robots:
                data.setdefault("standby_rates", {}).setdefault(robot, 1.875)
            data["active"] = {"registration_uid": uid, "registered_at": stamp,
                              "participants": robots, "profile": profile,
                              "readings": readings}
            self._write(data)

    def update(self, registration_uid, robot, percent, *, reset_baseline=False, now=None):
        """Record an actual reading; return internal diagnostics for the API.

        Reset skips rate learning even if the new percentage is lower. A first
        reading also skips learning. Smaller drops accumulate against a separate
        rate baseline until MIN_RATE_DROP_PERCENT is reached. Every reading still
        updates the displayed level. Increased readings require an explicit reset.
        No rate is inferred from estimated percentages. These diagnostics are not
        the 10-second payload.
        """
        with _LOCK:
            data = self._read()
            result = self._apply_reading(data, registration_uid, robot, percent,
                                         reset_baseline=reset_baseline, now=now)
            self._write(data)
            return result

    def update_many(self, registration_uid, readings, *, now=None):
        """Apply a nonempty batch with one timestamp and one atomic file write.

        Resolve short names against this registration's roster, reject duplicate
        resolved robots, and discard ALL in-memory changes if any entry is invalid.
        """
        uid = _name(registration_uid, "registration_uid")
        stamp, _ = _time(now)
        if not isinstance(readings, (list, tuple)) or not readings:
            raise ValueError("Provide at least one battery reading")
        with _LOCK:
            data = self._read()
            active = data["active"]
            if not active or active["registration_uid"] != uid:
                raise ValueError("Battery baseline does not match the current experiment")
            resolved = []
            seen = set()
            for entry in readings:
                if not isinstance(entry, (list, tuple)) or len(entry) != 3:
                    raise ValueError("Each reading must be [robot, percentage, reset_baseline]")
                name, percent, reset = entry
                name = _name(name, "robot").lower()
                matches = [r for r in active["participants"]
                           if name in {r.lower(), r.lower().removeprefix("twin-scout-")}]
                if len(matches) != 1:
                    raise ValueError("Robot is not an unambiguous participant: " + name)
                robot = matches[0]
                if robot in seen:
                    raise ValueError("Duplicate battery reading for " + robot)
                seen.add(robot)
                resolved.append((robot, percent, reset))
            results = []
            for robot, percent, reset in resolved:
                result = self._apply_reading(data, uid, robot, percent,
                                             reset_baseline=reset, now=stamp)
                remaining = data["active"]["readings"][robot]["percent"]
                rate = result["rate_percent_per_hour"]
                results.append({"scanner": robot, "reset_baseline": reset, **result,
                                "battery": {"estimated_percent": remaining,
                                            "estimated_remaining_minutes": remaining / rate * 60.0}})
            self._write(data)
            return {"measured_at": stamp, "results": results}

    def _apply_reading(self, data, registration_uid, robot, percent, *, reset_baseline=False, now=None):
        """Validate/update in-memory data only; caller owns lock and persistence."""
        uid = _name(registration_uid, "registration_uid")
        robot = _name(robot, "robot")
        percent = _percent(percent)
        if type(reset_baseline) is not bool:
            raise ValueError("reset_baseline must be a boolean")
        stamp, current = _time(now)
        with _LOCK:
            active = data["active"]
            if not active or active["registration_uid"] != uid:
                raise ValueError("Battery update does not match the active registration")
            if robot not in active["participants"]:
                raise ValueError("Robot is not a participant")
            if current < _time(active["registered_at"])[1]:
                raise ValueError("Reading predates registration")
            if robot in active.get("final_readings", {}):
                raise ValueError("Battery reading already finalized for " + robot)
            previous = active["readings"].get(robot)
            profile = active["profile"]
            learned = False
            new_reading = {"percent": percent, "measured_at": stamp}
            anchor = dict(new_reading)
            if previous:
                elapsed = (current - _time(previous["measured_at"])[1]).total_seconds()
                if elapsed <= 0:
                    raise ValueError("Reading must be later than the previous reading")
                drop = previous["percent"] - percent
                if not reset_baseline:
                    if drop < 0:
                        raise ValueError("Percentage increased; use reset_baseline for charging or battery replacement")
                    # Old Step-1 JSON has no separate anchor: its last actual
                    # reading becomes the first rate baseline after this upgrade.
                    old_anchor = previous.get("rate_anchor", previous)
                    anchor = {"percent": old_anchor["percent"],
                              "measured_at": old_anchor["measured_at"]}
                    accumulated_drop = anchor["percent"] - percent
                    if accumulated_drop >= MIN_RATE_DROP_PERCENT:
                        interval = (current - _time(anchor["measured_at"])[1]).total_seconds()
                        rate = accumulated_drop * 3600.0 / interval
                        rates = data["rates"].setdefault(robot, {})
                        previous_rate = rates.get(profile)
                        rates[profile] = rate if previous_rate is None else (
                            0.75 * previous_rate + 0.25 * rate)
                        history = data.setdefault("rate_history", {}).setdefault(robot, {})
                        history.setdefault(profile, []).append(f"{stamp}: {rate:.4f}")
                        learned = True
                        anchor = dict(new_reading)
            active.get("cutoffs", {}).pop(robot, None)
            active["readings"][robot] = dict(new_reading, rate_anchor=anchor)
            return {"rate_updated": learned,
                    "rate_percent_per_hour": self._rate(data, robot, profile)}

    @staticmethod
    def _rate(data, robot, profile):
        return data["rates"].get(robot, {}).get(profile, DEFAULT_RATES[profile])

    def mark_end(self, uid, stamp, reason, robots=None):
        """Keep the earliest per-robot end unless a scheduled shutdown supersedes it."""
        _, end = _time(stamp)
        with _LOCK:
            data = self._read()
            a = data["active"]
            if not a or not uid or a["registration_uid"] != uid:
                return
            changed = False
            for robot, reading in a["readings"].items():
                if robots is not None and robot not in robots:
                    continue
                if robot in a.get("final_readings", {}) or end <= _time(reading["measured_at"])[1]:
                    continue
                cuts = a.setdefault("cutoffs", {})
                if robot in cuts and (reason != "shutdown_scheduled" or
                                      cuts[robot]["reason"] == reason):
                    continue
                cuts[robot] = {"at": stamp, "reason": reason}
                changed = True
            if changed:
                self._write(data)

    def pending(self):
        with _LOCK:
            data = self._read()
            a = data["active"]
            if not a or not a["readings"]:
                return {}
            return {"registration_uid": a["registration_uid"], "profile": a["profile"],
                    "standby_rates": data.get("standby_rates", {}),
                    "pending": {r: {"baseline": v.get("rate_anchor", v),
                                    "cutoff": a.get("cutoffs", {}).get(r)}
                                for r, v in a["readings"].items()
                                if r not in a.get("final_readings", {})}}

    def finish(self, uid, percentages, overrides=None, *, measured_at=None, now=None):
        """One atomic morning batch. Never infer actual charge from elapsed time."""
        _, current = _time(now)
        measured_stamp, measured = _time(measured_at or current.strftime(TIME_FMT))
        if measured > current:
            raise ValueError("Measurement time cannot be in the future")
        overrides = overrides or {}
        if not percentages or set(overrides) - set(percentages):
            raise ValueError("Supply percentages and matching optional cutoff keys")
        with _LOCK:
            data = self._read()
            a = data["active"]
            if not a or uid != a["registration_uid"]:
                raise ValueError("Registration changed")
            results = {}
            for alias, percent in percentages.items():
                names = [r for r in a["readings"] if alias.strip().lower() in
                         (r.lower(), r.lower().removeprefix("twin-scout-"))]
                if len(names) != 1 or names[0] in results:
                    raise ValueError("Unknown, duplicate or unmeasured robot: " + alias)
                robot = names[0]
                cut = a.get("cutoffs", {}).get(robot, {})
                stamp = overrides.get(alias, cut.get("at"))
                if stamp == "running":
                    stamp = measured_stamp
                if not stamp or _time(stamp)[1] > measured:
                    raise ValueError("Missing cutoff or cutoff after reading for " + robot)
                if robot in a.get("final_readings", {}):
                    raise ValueError("Already finalized: " + robot)
                last = a["readings"][robot]
                if stamp <= last["measured_at"] or _percent(percent) > last["percent"]:
                    raise ValueError("Check cutoff, baseline and charging for " + robot)
                hours = (measured - _time(stamp)[1]).total_seconds() / 3600
                standby = data.get("standby_rates", {}).get(robot)
                record = {"at": stamp, "measured_at": measured_stamp, "percent": percent,
                          "standby_hours": round(hours, 4),
                          "reason": "manual" if alias in overrides else cut["reason"]}
                if hours and standby is None:
                    # A discharge spanning two states cannot identify both rates.
                    result = {"rate_updated": False, "reason": "unknown_standby_rate"}
                else:
                    rate = _number(standby, "standby rate") if hours else 0
                    if rate < 0:
                        raise ValueError("Negative standby rate for " + robot)
                    adjusted = percent + hours * rate
                    record["standby_drop_estimate"] = hours * rate
                    if adjusted > last["percent"]:
                        result = {"rate_updated": False, "reason": "inconsistent_standby_drop"}
                    else:
                        result = self._apply_reading(data, uid, robot, adjusted, now=stamp)
                        record["estimated_cutoff_percent"] = adjusted
                record.update(result)
                a.setdefault("final_readings", {})[robot] = record
                results[robot] = record
            self._write(data)
            return results

    def estimate(self, registration_uid, robot, *, now=None):
        """Only the two public fields, or None (no battery UI).

        The caller must pass the currently active registration UID. Passing None
        after experiment completion/deletion hides the previous estimates.
        """
        return self.estimates(registration_uid, [robot], now=now).get(robot)

    def estimates(self, registration_uid, robots, *, now=None):
        """One consistent read for all robots in a 10-second snapshot."""
        _, current = _time(now)
        with _LOCK:
            data = self._read()
            active = data["active"]
            if not active or active["registration_uid"] != registration_uid:
                return {}
            result = {}
            for robot in robots:
                reading = active["readings"].get(robot)
                if reading is None:
                    continue
                elapsed = (current - _time(reading["measured_at"])[1]).total_seconds()
                if elapsed < 0:
                    continue
                rate = self._rate(data, robot, active["profile"])
                remaining = max(0.0, reading["percent"] - rate * elapsed / 3600.0)
                result[robot] = {"estimated_percent": remaining,
                                 "estimated_remaining_minutes": remaining / rate * 60.0}
            return result
