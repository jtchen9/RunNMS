"""Retention for diagnostic streams only. Never trim pending delivery queues."""

HISTORY_SECONDS = 48 * 3600

# Use the server-generated entry ID as the clock. A key TTL alone would keep
# old entries forever on a busy stream. EXPIRE also covers the last idle period.
STREAM_LUA = """
local function append_history(key, cap, fields)
    local id = redis.call('XADD', key, 'MAXLEN', '~', cap, '*', unpack(fields))
    local ttl = __SECONDS__
    redis.call('EXPIRE', key, ttl)
    local cutoff = tonumber(string.match(id, '^%d+')) - ttl * 1000
    if cutoff > 0 then
        local minid = string.format('%.0f-0', cutoff)
        local trimmed = redis.pcall('XTRIM', key, 'MINID', minid)
        if type(trimmed) == 'table' and trimmed.err then
            -- Older servers may lack MINID. Keep the boundary millisecond.
            local last = string.format('%.0f', cutoff - 1)
            while true do
                local rows = redis.call('XRANGE', key, '-', last, 'COUNT', 128)
                for _, row in ipairs(rows) do redis.call('XDEL', key, row[1]) end
                if #rows < 128 then break end
            end
        end
    end
    return id
end
""".replace("__SECONDS__", str(HISTORY_SECONDS))

_APPEND = STREAM_LUA + """
local cap = table.remove(ARGV, 1)
return append_history(KEYS[1], cap, ARGV)
"""


def append_history(client, stream, fields, maxlen):
    flat = [v for pair in fields.items() for v in pair]
    return client.eval(_APPEND, 1, stream, maxlen, *flat)
