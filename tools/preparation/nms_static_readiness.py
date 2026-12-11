"""Registration-time readiness for the specific targets of an accepted CSV."""
import asyncio
import json
import time
import uuid

import config
import utility
from fastapi import HTTPException


async def check_targets(names, t0=None, *, preparation_uid=None, owns_attempt=None, ax210_profiles=None):
    """Check all targets; no t0 means an independent 150-second health budget.

    Existing callers supplying t0 retain their lead-time checks. Preparation
    callers can omit t0 and choose the experiment start only after readiness.
    """
    r = config.r
    now = utility.parse_local_dt(utility.local_ts())
    # Keep time for the existing registration/reset/enqueue steps.
    budget = 150.0 if t0 is None else min(150.0, (t0 - now).total_seconds() - 5)
    if budget <= 0:
        raise HTTPException(409, "Insufficient lead time for startup checks; choose a later t0.")
    deadline = time.monotonic() + budget
    if not r.ping():
        raise HTTPException(503, "Startup failed: Redis unavailable")
    from tools.preparation.nms_preparation_policy import pose_required
    robots, statuses, pending = [], {}, {}
    ax210_profiles = ax210_profiles or {}
    async def require_poll(name):
        # Recent reporting alone does not establish that command polling works.
        end = min(deadline, time.monotonic() + 30)
        while True:
            if owns_attempt is not None and not owns_attempt():
                raise HTTPException(409, "Preparation cancelled")
            meta = r.hgetall(config.key_scanner_meta(name))
            try:
                current = utility.parse_local_dt(utility.local_ts())
                ages = [(current-utility.parse_local_dt(meta[k])).total_seconds() for k in ("last_seen", "last_poll")]
                fresh = all(0 <= a <= 30 for a in ages)
            except (KeyError, TypeError, ValueError):
                fresh = False
            if fresh and meta.get("registration_status") not in {"pending", "failed"}:
                return
            if time.monotonic() >= end:
                raise HTTPException(409, f"Startup: {name} not polling or registration incomplete")
            await asyncio.sleep(.25)
    for name in sorted(set(names)):
        meta = r.hgetall(config.key_scanner_meta(name))
        try:
            age = (now - utility.parse_local_dt(meta['last_seen'])).total_seconds()
        except (KeyError, TypeError, ValueError):
            age = None
        kind = str(meta.get('device_type', '')).lower()
        if age is None or not 0 <= age <= 30 or kind not in ('robot', 'ap'):
            raise HTTPException(409, f"Startup: {name} offline, stale or unknown")
        if kind == 'robot':
            if pose_required(name):
                robots.append(name)
            else:
                await require_poll(name)
                statuses[name] = 'connected and polling; mobility checks not required'
        else:
            statuses[name] = 'connected'
    jobs = [(name, 'health.check.static', 'static_health_v1', {})
            for name in robots]
    jobs.extend((name, 'health.check.ax210_profiles', 'ax210_profile_health_v1',
                 {'profile_uuids': sorted(profiles)})
                for name, profiles in sorted(ax210_profiles.items()))
    try:
        for name, action, schema, extra_args in jobs:
            if owns_attempt is not None and not owns_attempt():
                raise HTTPException(409,"Preparation cancelled")
            nonce = uuid.uuid4().hex
            tail = r.xrevrange(config.key_cmdack_stream(name), count=1)
            stamp = utility.local_ts()
            xid = r.xadd(config.key_cmd_stream(name), {
                'category':'health', 'action':action,
                **({'preparation_uid':preparation_uid} if preparation_uid else {}),
                'execute_at':stamp, 'created_at':stamp,
                'args_json':json.dumps({'request_id':nonce,
                                        'expires_ts':time.time()+max(0,deadline-time.monotonic()),
                                        **extra_args})})
            pending[name, action] = [xid, nonce, tail[0][0] if tail else '0-0', schema, extra_args]
        while pending:
            if owns_attempt is not None and not owns_attempt():
                raise HTTPException(409,"Preparation cancelled")
            if time.monotonic() >= deadline:
                suffix = (". Experiment not registered; choose a later t0."
                          if t0 is not None else ". Health checks did not pass.")
                raise HTTPException(409, "Startup check timed out: " + ', '.join(f'{name} ({action})' for name, action in pending) + suffix)
            for (name, action), item in list(pending.items()):
                xid, nonce, cursor, schema, extra_args = item
                for ack_id, fields in r.xrange(config.key_cmdack_stream(name), min='('+cursor, count=200):
                    item[2] = ack_id
                    if fields.get('cmd_id') != xid:
                        continue
                    try:
                        detail = json.loads(fields.get('detail',''))
                    except (ValueError,TypeError):
                        detail = {}
                    if not (isinstance(detail, dict) and fields.get('status') == 'ok'
                            and detail.get('schema') == schema
                            and detail.get('request_id') == nonce and detail.get('status') == 'PASS'
                            and all(detail.get(key) == value for key, value in extra_args.items())):
                        reason = detail.get('reason') if isinstance(detail, dict) else ''
                        raise HTTPException(409, f"Startup failed: {name}: {reason or fields.get('detail') or 'invalid reply'}")
                    if action == 'health.check.static':
                        statuses[name] = 'static PASS'
                    del pending[name, action]  # normal cmd_ack deletes the command
                    break
            if pending:
                await asyncio.sleep(0.25)  # polling and ACK endpoints remain available
    finally:
        for (name, _), (xid, *_rest) in pending.items():
            r.xdel(config.key_cmd_stream(name), xid)
    if t0 is not None and (t0 - utility.parse_local_dt(utility.local_ts())).total_seconds() < 5:
        raise HTTPException(409, "Startup finished too close to t0; choose a later t0.")
    for name in ax210_profiles:
        statuses[name] += "; AX210 profile PASS"
    return statuses
