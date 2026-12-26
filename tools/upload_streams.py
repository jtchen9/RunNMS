"""Only robot scan and AP telemetry streams belong to this reset policy."""

UPLOAD_SECONDS = 48 * 3600


def registration_streams(config, participants):
    # Northbound consumes the entire device registry, including APs absent
    # from the script. Include first-time participants before their first poll.
    names = sorted(set(participants) | config.r.smembers(config.KEY_REGISTRY))
    keys = set()
    with config.r.pipeline(transaction=False) as pipe:
        for name in names:
            pipe.hget(config.key_scanner_meta(name), "device_type")
            pipe.exists(config.key_uplink_stream(name))
            pipe.exists(config.key_ap_uplink_stream(name))
        values = iter(pipe.execute())
    for name in names:
        device, robot_exists, ap_exists = next(values), next(values), next(values)
        ap = device == "ap" or (not device and name.upper().startswith("AP"))
        if robot_exists or not ap:
            keys.add(config.key_uplink_stream(name))
        if ap_exists or ap:
            keys.add(config.key_ap_uplink_stream(name))
    return sorted(keys)


def reset_uploads(pipe, keys, deadline_ms):
    # Inside registration MULTI. Exact MAXLEN 0 creates an empty stream,
    # retaining the last ID so late XDELs cannot remove new entries.
    for key in keys:
        pipe.xadd(key, {"init": "1"}, maxlen=0, approximate=False)
        pipe.pexpireat(key, deadline_ms)


# First reports outside registration still need bounded retention. A device
# joining mid-run inherits the preparation deadline. Never refresh a live TTL.
EXPIRY_LUA = """
local function bound_upload(queue, active, seconds)
    if redis.call('PTTL', queue) == -1 and redis.call('TYPE', queue).ok == 'stream' then
        local left = redis.call('PTTL', active)
        local limit = seconds * 1000
        if left >= 0 then limit = math.min(left, limit) end
        redis.call('PEXPIRE', queue, math.max(1, limit))
    end
end
"""


def append_upload(config, queue, fields, maxlen):
    active = config.KEY_EXPERIMENT_REGISTRY + ":preparation:active"
    with config.r.pipeline(transaction=True) as pipe:
        pipe.xadd(queue, fields, maxlen=maxlen, approximate=True)
        pipe.eval(EXPIRY_LUA + "bound_upload(KEYS[1], KEYS[2], tonumber(ARGV[1]))",
                  2, queue, active, UPLOAD_SECONDS)
        pipe.execute()
