"""One-time RunNMS migration. Default inventory and dry-run/verify are read-only."""
import argparse
from collections import Counter, defaultdict
from dataclasses import dataclass, field
import hashlib
import json
from pathlib import Path
import re
import sys

from redis.exceptions import RedisError, WatchError

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tools.redis_retention import HISTORY_SECONDS

REG = "nms:experiment:registry"
ACTIVE = REG + ":preparation:active"
LOCK = REG + ":startup_lock"
PROBE = REG + ":preparation_web_probe:"
CURRENT = PROBE + "current"
INDEX = PROBE + "registrations"
RECORD = PROBE + "record:"
RESULT = REG + ":completion:last_result"
TEMP = "nms:traffic:events:temp"
TRAFFIC_CMD = "nms:traffic:cmd"
REMOTE = re.compile(r"nms:traffic:remote:(handoff|execution|accepted):.+")
MONITOR = re.compile(r"nms:monitor:latest:[^:]+")
UPLOAD = re.compile(r"nms:(?:ap_)?uplink:[^:]+")
ACK = re.compile(r"nms:cmdack:[^:]+")
UID = re.compile("[0-9a-f]{32}")


class Unsafe(RuntimeError):
    pass


def family(key):
    if key.startswith(PROBE):
        return PROBE.rstrip(":")
    depth = 4 if key.startswith("nms:traffic:remote:") else (
        3 if key.startswith(("nms:traffic:", "nms:monitor:")) else 2)
    return ":".join(key.split(":")[:depth])


def inventory(r):
    groups = defaultdict(Counter)
    keys = sorted(set(r.scan_iter(match="nms:*", count=500)))
    with r.pipeline(transaction=False) as pipe:
        for k in keys:
            pipe.memory_usage(k).ttl(k)
        values = iter(pipe.execute())
        for k in keys:
            size, ttl = next(values), next(values)
            if ttl == -2 or size is None:
                continue
            for g in (groups[family(k)], groups["TOTAL"]):
                g["keys"] += 1
                g["bytes"] += size
                g["persistent" if ttl == -1 else "short" if ttl <= HISTORY_SECONDS else "long"] += 1
    print("  Keys        KiB  NoTTL  <=48h   >48h  Family")
    for name in sorted(groups, key=lambda x: (x == "TOTAL", x)):
        g = groups[name]
        print(f"{g['keys']:6} {g['bytes']/1024:10.2f} {g['persistent']:6} "
              f"{g['short']:6} {g['long']:6}  {name}")


def digest(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


@dataclass
class Plan:
    target: str
    actions: dict = field(default_factory=dict)
    skipped: dict = field(default_factory=dict)
    blocked: list = field(default_factory=list)
    watch: set = field(default_factory=lambda: {REG, ACTIVE, LOCK, CURRENT, INDEX, TRAFFIC_CMD})

    @property
    def token(self):
        return digest([self.target, HISTORY_SECONDS, self.actions])[:20]


def closed_probe(raw, uid):
    try:
        d = json.loads(raw)
        s = d["snapshot"]
        return (d["registered"] is True and d["locally_closed"] is True
                and d["probe_deleted"] is True and s["registration_uid"] == uid
                and s["experiment_id"].startswith("PreparationProtocol_")
                and not any(d.get(k) for k in ("pending_events", "event_batch", "state_queue", "blocked")))
    except (ValueError, TypeError, KeyError, AttributeError):
        return False


def content(r, k, kind):
    if kind == "string":
        return r.get(k)
    if kind == "set":
        return sorted(r.smembers(k))
    return r.xrange(k)


def plan(r, target):
    out = Plan(target)
    keys = sorted(set(r.scan_iter(match="nms:*", count=500)))
    sec, usec = r.time()
    cutoff = (sec - HISTORY_SECONDS) * 1000 + usec // 1000
    eligible = set()
    for k in keys:
        if k.startswith(RECORD):
            uid = k[len(RECORD):]
            out.watch.add(k)
            if UID.fullmatch(uid) and r.type(k) == "string" and closed_probe(r.get(k), uid):
                eligible.add(uid)

    if r.exists(ACTIVE, LOCK):
        out.blocked.append("Preparation or lifecycle lock is active")
    if r.exists(TRAFFIC_CMD) and (r.type(TRAFFIC_CMD) != "stream" or r.xlen(TRAFFIC_CMD)):
        out.blocked.append("Pending traffic commands")
    if any(k.startswith("nms:traffic:_temp:running:") for k in keys):
        out.blocked.append("Traffic execution still running")
    if r.exists(REG):
        rows = r.xrange(REG, count=2) if r.type(REG) == "stream" else []
        row = rows[0][1] if len(rows) == 1 else {}
        if not (row.get("state") in ("completed", "finalized") and
                row.get("final_result") == "success" and row.get("finalize_notified_at")):
            out.blocked.append("Registry active, mixed, or lacking successful finalization evidence")

    for k in keys:
        history = k == TEMP or ACK.fullmatch(k)
        if history or UPLOAD.fullmatch(k) or k == REG:
            expected = "stream"
        elif k == INDEX:
            expected = "set"
        elif k in (CURRENT, RESULT) or k.startswith(RECORD) or MONITOR.fullmatch(k) or REMOTE.fullmatch(k):
            expected = "string"
        else:
            continue
        ttl_ms = r.pttl(k)
        if ttl_ms > HISTORY_SECONDS * 1000:
            out.skipped[k] = "existing TTL exceeds 48 hours"
        if ttl_ms != -1:
            continue
        if r.type(k) != expected:
            out.skipped[k] = "unexpected type"
        elif k == REG and out.blocked:
            out.skipped[k] = "registry protected"
        elif k.startswith(RECORD) and k[len(RECORD):] not in eligible:
            out.skipped[k] = "probe not confirmed closed and drained"
        elif k == CURRENT and r.get(k) not in eligible:
            out.skipped[k] = "unresolved probe pointer"
        elif k == INDEX and not r.smembers(k).issubset(eligible):
            out.skipped[k] = "index includes unresolved probe"
        elif UPLOAD.fullmatch(k) and r.xlen(k):
            out.skipped[k] = "pending uploads preserved"
        elif expected == "stream" and r.xinfo_groups(k):
            out.skipped[k] = "consumer groups present"
        else:
            value = content(r, k, expected)
            old = []
            if history:
                old = [xid for xid, _ in value if int(xid.split("-")[0]) < cutoff]
            after = value[len(old):] if old else value
            out.actions[k] = (digest(value), old, digest(after))
            out.watch.add(k)
    return out


def describe(p):
    for name, count in sorted(Counter(family(k) for k in p.actions).items()):
        print(f"TTL 48h   {count:5}  {name}")
    for k, (_, ids, _) in p.actions.items():
        if not REMOTE.fullmatch(k):
            print("  EXPIRE", k)
        if ids:
            print(f"TRIM      {len(ids):5}  {k}")
    for k, why in p.skipped.items():
        print("KEEP", k, "-", why)
    print("Keys to expire:", len(p.actions), "Old history entries to remove:",
          sum(len(a[1]) for a in p.actions.values()))
    for why in p.blocked:
        print("BLOCKED:", why)


def verify_changes(r, p):
    for k, (_, _, kept) in p.actions.items():
        remaining = r.pttl(k)
        if not (HISTORY_SECONDS - 300) * 1000 <= remaining <= HISTORY_SECONDS * 1000:
            raise Unsafe("TTL verification failed: " + k)
        if digest(content(r, k, r.type(k))) != kept:
            raise Unsafe("Content changed during verification: " + k)


def execute(r, p, confirmation):
    if p.blocked or not p.actions or confirmation != p.token:
        raise Unsafe("Blocked, empty or unconfirmed plan. Repeat dry-run.")
    with r.pipeline() as pipe:
        pipe.watch(*sorted(p.watch))
        fresh = plan(pipe, p.target)
        if fresh.blocked or fresh.token != confirmation or not fresh.watch.issubset(p.watch):
            raise Unsafe("Plan changed. Repeat dry-run.")
        pipe.multi()
        for k, (_, ids, _) in p.actions.items():
            for i in range(0, len(ids), 500):
                pipe.xdel(k, *ids[i:i+500])
            pipe.expire(k, HISTORY_SECONDS)
        replies = iter(pipe.execute())
        for k, (_, ids, _) in p.actions.items():
            for i in range(0, len(ids), 500):
                if next(replies) != len(ids[i:i+500]):
                    raise Unsafe("Unexpected trim count: " + k)
            if not next(replies):
                raise Unsafe("Expiry failed: " + k)
    verify_changes(r, p)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("mode", nargs="?", default="inventory",
                        choices=("inventory", "dry-run", "execute", "verify"))
    parser.add_argument("--confirm")
    args = parser.parse_args(argv)
    if (args.mode == "execute") != bool(args.confirm):
        parser.error("Only execute requires --confirm TOKEN from dry-run")
    import config
    if config.KEY_PREFIX != "nms:" or config.KEY_EXPERIMENT_REGISTRY != REG:
        raise Unsafe("Unexpected NMS configuration")
    r = config.r
    db = r.connection_pool.connection_kwargs.get("db", 0)
    target = f"{config.hostname}/{config.NMS_NAME}/db{db}/{r.info('server')['run_id']}"
    print("Target:", target, "Mode:", args.mode)
    if args.mode == "inventory":
        inventory(r)
        return 0
    p = plan(r, target)
    describe(p)
    if args.mode == "execute":
        execute(r, p, args.confirm)
        print("Verified TTL and contents of", len(p.actions), "changed keys.")
        p = plan(r, target)
        describe(p)
    if args.mode in ("execute", "verify"):
        if p.blocked or p.actions or p.skipped:
            print("REVIEW: remaining candidates, protected records or active work.")
            return 1
        print("PASS: no remaining legacy candidates in scope.")
    elif p.actions and not p.blocked:
        print(r"After review: python .\tools\redis_legacy_cleanup.py execute --confirm", p.token)
    return int(bool(p.blocked))


if __name__ == "__main__":
    try:
        sys.exit(main())
    except WatchError:
        sys.exit("Concurrent change. No transaction committed. Repeat dry-run.")
    except (RedisError, Unsafe) as error:
        sys.exit(f"STOP: {error}. Run verify before retrying.")
