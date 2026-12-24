"""The Lua script behind ``RedisCacheClient.write_at_counters``.

Only while each of the ARGV[1] counters at KEYS[1..] reads its expected value
(absent reads 0): move each counter by its count, give the counters and the
ARGV[3] keys after them TTL ARGV[2], and write a value and a TTL from ARGV per
key after those. 1 when written, 0 when refused.

Redis does not undo a failed script's writes, so every input is checked
before the first one, and a bad one is an error that changes nothing:
counters, expected values and moves are canonical non-negative integers
(``0``, or digits without a leading zero, the form INCRBY takes) of at most
15 digits, which Lua compares exactly and a move cannot carry past; every TTL
is a positive integer of at most ``MAX_TTL_S`` seconds, which EXPIRE and SET
take without overflowing.
"""

MAX_TTL_S = 2**31 - 1  # about 68 years

WRITE_AT_COUNTERS_LUA = """
local MAX_COUNT, MAX_TTL = 999999999999999, %d
local function count(s)
    if type(s) ~= 'string' or #s > 15 or not (s == '0' or string.match(s, '^[1-9]%%d*$')) then
        return nil
    end
    return tonumber(s)
end
local function life(s)
    local v = count(s)
    if v and v > 0 and v <= MAX_TTL then return v end
end
local n, ttl, renew = count(ARGV[1]), life(ARGV[2]), count(ARGV[3])
if not n or not ttl or not renew or #KEYS < n + renew or #ARGV ~= 3 + 2 * (#KEYS - renew) then
    return redis.error_reply('write_at_counters: bad arguments')
end
local refused, moves = false, {}
for i = 1, n do
    local held = count(redis.call('get', KEYS[i]) or '0')
    local expected, by = count(ARGV[2 + 2 * i]), count(ARGV[3 + 2 * i])
    if not held then
        return redis.error_reply('counter ' .. KEYS[i] .. ' is not a count')
    end
    if not expected or not by or held + by > MAX_COUNT then
        return redis.error_reply('counter ' .. KEYS[i] .. ': bad expected value or move')
    end
    moves[i] = by
    refused = refused or held ~= expected
end
local at = 4 + 2 * n
for i = n + renew + 1, #KEYS do
    if not life(ARGV[at + 1]) then
        return redis.error_reply('key ' .. KEYS[i] .. ': bad TTL')
    end
    at = at + 2
end
if refused then
    return 0
end
for i = 1, n do
    if moves[i] > 0 then redis.call('incrby', KEYS[i], moves[i]) end
    redis.call('expire', KEYS[i], ttl)
end
for i = n + 1, n + renew do
    redis.call('expire', KEYS[i], ttl)
end
at = 4 + 2 * n
for i = n + renew + 1, #KEYS do
    redis.call('set', KEYS[i], ARGV[at], 'EX', ARGV[at + 1])
    at = at + 2
end
return 1
""" % MAX_TTL_S
