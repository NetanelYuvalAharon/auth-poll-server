import { Poll, pollStatus, summarizeOptions } from '../models/poll.model.js';
import { redis, subscriber } from '../redis.js';
import { EVENTS_CHANNEL } from '../live/keys.js';
import { readLive, liveResults, ensureLive } from '../live/poll-live.js';

/**
 * Results of a poll (the part that is the same for every viewer), in two levels:
 *
 *   L1  in-process map, OPEN_TTL_MS for open polls. Concurrent misses share
 *       one lookup ("single flight"), so N requests/s cost ~1 lookup/s.
 *   L2  Redis: live counts of open polls (and of recently closed ones).
 *       One round trip, no MongoDB.
 *   ->  MongoDB only for polls that are no longer in Redis (closed and
 *       expired) or when Redis is unreachable.
 *
 * Changes every instance must see at once (terminate) are broadcast over
 * Redis Pub/Sub and drop the L1 entry on every instance.
 */

export const OPEN_TTL_MS = 1000;
export const CLOSED_TTL_MS = 60 * 60 * 1000;
const MAX_ENTRIES = 10_000;

/** pollId -> { value, expiresAt } | { pending: Promise } */
const entries = new Map();

export const cacheStats = { hits: 0, misses: 0, redisReads: 0, dbReads: 0 };

let lastRedisErrorLog = 0;

async function loadFromMongo(pollId) {
  cacheStats.dbReads++;
  const poll = await Poll.findById(pollId, { options: 1, status: 1, endsAt: 1, version: 1 }).lean();
  if (!poll) return null;
  const { totalVotes, options } = summarizeOptions(poll.options);
  return { id: pollId, version: poll.version ?? 0, status: pollStatus(poll), endsAt: poll.endsAt, totalVotes, options };
}

async function load(pollId) {
  let redisOk = true;
  try {
    cacheStats.redisReads++;
    const [live] = await readLive([pollId]);
    if (live) return liveResults(pollId, live);
  } catch (err) {
    redisOk = false;
    if (Date.now() - lastRedisErrorLog > 5000) {
      lastRedisErrorLog = Date.now();
      console.error('Results: Redis unavailable, reading MongoDB:', err.message);
    }
  }

  const results = await loadFromMongo(pollId);
  if (results?.status === 'open' && redisOk) {
    // Open but not in Redis (created before Redis, or Redis lost it): rebuild in the background.
    ensureLive(pollId).catch((err) => console.error(`Rebuilding poll ${pollId} failed:`, err.message));
  }
  return results;
}

function ttlFor(results, now) {
  if (!results) return OPEN_TTL_MS; // cache "not found" briefly too
  if (results.status !== 'open') return CLOSED_TTL_MS;
  // Never cache an open poll past its deadline, so "ended" shows up on time.
  return Math.max(0, Math.min(OPEN_TTL_MS, new Date(results.endsAt).getTime() - now));
}

function store(pollId, value) {
  if (!entries.has(pollId) && entries.size >= MAX_ENTRIES) {
    // Map keeps insertion order: drop the oldest entry.
    entries.delete(entries.keys().next().value);
  }
  const now = Date.now();
  entries.set(pollId, { value, expiresAt: now + ttlFor(value, now) });
}

/** Results for a poll (or null if it does not exist), from cache when fresh. */
export async function getResults(pollId) {
  const entry = entries.get(pollId);
  if (entry?.pending) {
    cacheStats.hits++;
    return entry.pending;
  }
  if (entry && entry.expiresAt > Date.now()) {
    cacheStats.hits++;
    return entry.value;
  }

  cacheStats.misses++;
  const pending = load(pollId)
    .then((value) => {
      // Only store if nobody invalidated the entry while we were loading.
      if (entries.get(pollId)?.pending === pending) store(pollId, value);
      return value;
    })
    .catch((err) => {
      if (entries.get(pollId)?.pending === pending) entries.delete(pollId); // let the next request retry
      throw err;
    });
  entries.set(pollId, { pending });
  return pending;
}

/** Drop a poll's cached results in this process only. */
export function invalidateResults(pollId) {
  entries.delete(pollId);
}

/** Drop a poll's cached results here and on every other instance. */
export async function broadcastPollChanged(pollId) {
  invalidateResults(pollId);
  try {
    await redis.publish(EVENTS_CHANNEL, JSON.stringify({ type: 'changed', pollId }));
  } catch (err) {
    // Other instances will still pick the change up when their entry expires (<= 1 s).
    console.error('Publishing poll change failed:', err.message);
  }
}

/** Listen for changes published by any instance (including this one). */
export async function startCacheSync() {
  subscriber.on('message', (channel, message) => {
    if (channel !== EVENTS_CHANNEL) return;
    try {
      const { pollId } = JSON.parse(message);
      if (pollId) invalidateResults(pollId);
    } catch {
      // ignore malformed messages
    }
  });
  await subscriber.subscribe(EVENTS_CHANNEL);
}
