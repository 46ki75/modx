-- KEYS: snapshot, optional size ledger and recency index (one Redis hash slot).
-- ARGV: operation, next cursor, compressed data, TTL, optional limit and overhead.
local snapshot, sizes, recent = KEYS[1], KEYS[2], KEYS[3]
local operation, cursor, data, ttl = ARGV[1], ARGV[2], ARGV[3], ARGV[4]
if operation == 'create' then
    if redis.call('EXISTS', snapshot) == 1 then return 0 end
elseif redis.call('HGET', snapshot, 'owner') ~= cursor then
    return 0
end
local parent = redis.call('HGET', snapshot, 'head') or ''

if sizes then
    -- Index members are digests, never arbitrary Redis keys. Derive every
    -- eviction target from the trusted history prefix, even for a corrupt index.
    local prefix, id = string.match(snapshot, '^(.*:)(%x+)$')
    local used = tonumber(redis.call('HGET', sizes, 'bytes') or '0')
    local function retire(member, cost)
        redis.call('DEL', prefix .. member)
        redis.call('ZREM', recent, member)
        redis.call('HDEL', sizes, member)
        used = redis.call('HINCRBY', sizes, 'bytes', -cost)
    end

    -- Inference succeeded. Even if its successor cannot fit, the old cursor
    -- is spent. Remove data before releasing space and reserve before writing:
    -- Redis does not roll back earlier commands on a script error.
    if operation == 'continue' then
        local previous = tonumber(redis.call('HGET', sizes, id))
        if not previous or previous <= 0 or previous > used then return 0 end
        retire(id, previous)
    end
    local cost = #data + tonumber(ARGV[6])
    local available = tonumber(ARGV[5]) - cost
    if #data == 0 or available < 0 then return 0 end
    if used > available then
        -- TTL removes snapshots independently. Their charges are conservative
        -- until reclaimed here, oldest first. Bound work under the Redis lock.
        local victims, reclaimable = {}, 0
        local function consider(member)
            if #member ~= #id or not string.match(member, '^%x+$') then
                redis.call('ZREM', recent, member)
                return
            end
            local size = tonumber(redis.call('HGET', sizes, member))
            if not size or size <= 0 or size > used - reclaimable then return end
            local state = redis.call('HMGET', prefix .. member, 'head', 'owner')
            if state[2] then return end -- in-flight continuation
            if not state[1] then
                retire(member, size)
            else
                table.insert(victims, {member, size})
                reclaimable = reclaimable + size
            end
        end
        for _, member in ipairs(redis.call('ZRANGE', recent, 0, 31)) do
            consider(member)
            if used - reclaimable <= available then break end
        end
        -- Never discard live threads for a replacement that still won't fit.
        if used - reclaimable > available then return 0 end
        for _, victim in ipairs(victims) do retire(victim[1], victim[2]) end
    end
    redis.call('HINCRBY', sizes, 'bytes', cost)
    redis.call('HSET', sizes, id, cost)
    local sequence = redis.call('HINCRBY', sizes, 'sequence', 1)
    redis.call('ZADD', recent, sequence, id)
    redis.call('EXPIRE', sizes, ttl)
    redis.call('EXPIRE', recent, ttl)
elseif #data == 0 then
    return redis.call('DEL', snapshot)
end

redis.call('HSET', snapshot, 'parent', parent, 'head', cursor, 'data', data)
if not sizes then redis.call('HDEL', snapshot, 'owner') end
return redis.call('EXPIRE', snapshot, ttl)
