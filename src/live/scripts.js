/**
 * Lua scripts run by Redis as one uninterruptible step, so their checks and
 * writes cannot interleave with another request. The clock comes from Redis
 * (TIME), so every server instance agrees on when a poll ends.
 *
 * Results are arrays: [code, ...]. code >= 0 is success (the new version);
 * negative codes are errors (see poll-live.js).
 */

const NOW_MS = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
`;

/**
 * KEYS: meta, votes, counts, stream   ARGV: userId, optionId
 * -1 not in Redis   -2 closed (+status)   -3 already voted (+optionId)   -4 unknown option
 */
export const VOTE_SCRIPT = `
local m = redis.call('HMGET', KEYS[1], 'status', 'endsAt')
if not m[1] then return {-1} end
${NOW_MS}
if m[1] ~= 'open' then return {-2, m[1]} end
if tonumber(m[2]) <= now then return {-2, 'ended'} end
if redis.call('HEXISTS', KEYS[3], ARGV[2]) == 0 then return {-4} end
if redis.call('HSETNX', KEYS[2], ARGV[1], ARGV[2]) == 0 then
  return {-3, redis.call('HGET', KEYS[2], ARGV[1])}
end
redis.call('HINCRBY', KEYS[3], ARGV[2], 1)
redis.call('XADD', KEYS[4], '*', 'u', ARGV[1], 'o', ARGV[2], 't', now)
return {redis.call('HINCRBY', KEYS[1], 'version', 1)}
`;

/**
 * KEYS: meta   ARGV: userId
 * -1 not in Redis   -2 closed (+status)   -5 not the creator
 * success: {version, terminatedAtMs}
 */
export const TERMINATE_SCRIPT = `
local m = redis.call('HMGET', KEYS[1], 'status', 'endsAt', 'createdBy')
if not m[1] then return {-1} end
if m[3] ~= ARGV[1] then return {-5} end
${NOW_MS}
if m[1] ~= 'open' then return {-2, m[1]} end
if tonumber(m[2]) <= now then return {-2, 'ended'} end
redis.call('HSET', KEYS[1], 'status', 'terminated', 'terminatedAt', now)
return {redis.call('HINCRBY', KEYS[1], 'version', 1), now}
`;
