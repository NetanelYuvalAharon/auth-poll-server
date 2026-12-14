import { redis, consumerName, HttpError } from '../redis.js';
import { keys, ACTIVE_POLLS, FLUSH_GROUP } from './keys.js';
import { Poll, pollStatus, summarizeOptions } from '../models/poll.model.js';
import { Vote } from '../models/vote.model.js';

/**
 * Live state of polls in Redis (phase 2 of scaling).
 *
 * While a poll is open, Redis is the source of truth for its status, version,
 * vote counts and who voted. MongoDB is updated in the background by the vote
 * flusher (vote-flusher.js) and becomes the source of truth again once the
 * poll is closed and its Redis keys expire.
 */

/** Keys of a poll stay at most this long if the flusher never finalizes them. */
const SAFETY_TTL_S = 7 * 24 * 3600;
const HYDRATE_LOCK_MS = 30_000;
const HYDRATE_WAIT_MS = 5_000;

const toMs = (d) => new Date(d).getTime();

/** Writes a poll's complete live state. meta is written last: its presence means "ready". */
async function writeLiveState(poll, counts) {
  const id = poll._id.toString();
  const options = poll.options.map((o) => ({ id: o._id.toString(), text: o.text }));

  const multi = redis.multi();
  multi.del(keys.counts(id));
  multi.hset(keys.counts(id), Object.fromEntries(options.map((o) => [o.id, counts.get(o.id) ?? 0])));
  // Consumer group for the vote flusher; "$" = only events added from now on.
  multi.xgroup('CREATE', keys.stream(id), FLUSH_GROUP, '$', 'MKSTREAM');
  multi.zadd(ACTIVE_POLLS, toMs(poll.endsAt), id);
  multi.hset(keys.meta(id), {
    status: poll.status === 'terminated' ? 'terminated' : 'open',
    endsAt: toMs(poll.endsAt),
    version: poll.version ?? 0,
    createdBy: poll.createdBy?._id?.toString() ?? poll.createdBy?.toString() ?? '',
    options: JSON.stringify(options),
  });
  for (const key of keys.all(id)) multi.expire(key, SAFETY_TTL_S);
  const replies = await multi.exec();
  for (const [err] of replies) {
    // BUSYGROUP: the group already exists (state is being rebuilt) - fine.
    if (err && !String(err.message).startsWith('BUSYGROUP')) throw err;
  }
}

/** Called right after a poll is created in MongoDB. */
export async function initLivePoll(poll) {
  await writeLiveState(poll, new Map());
}

/**
 * Makes sure an open poll's live state exists in Redis, rebuilding it from
 * MongoDB if needed (poll created before Redis was added, or Redis lost its
 * data). Returns the poll's MongoDB status when it is not live-able:
 *   'ready' | 'missing' (no such poll) | 'ended' | 'terminated'
 */
export async function ensureLive(pollId) {
  if (await redis.exists(keys.meta(pollId))) return 'ready';

  const poll = await Poll.findById(pollId).lean();
  if (!poll) return 'missing';
  const status = pollStatus(poll);
  if (status !== 'open') return status;

  // Only one instance rebuilds; the others wait for meta to appear.
  const locked = await redis.set(keys.hydrateLock(pollId), consumerName, 'PX', HYDRATE_LOCK_MS, 'NX');
  if (!locked) {
    const until = Date.now() + HYDRATE_WAIT_MS;
    while (Date.now() < until) {
      await new Promise((r) => setTimeout(r, 50));
      if (await redis.exists(keys.meta(pollId))) return 'ready';
    }
    throw new HttpError(503, 'Poll is being loaded, try again');
  }

  try {
    // Who voted and the counts are rebuilt from the same source (Vote documents),
    // so they always agree with each other.
    const counts = new Map();
    let batch = {};
    let size = 0;
    const flush = async () => {
      if (size) await redis.hset(keys.votes(pollId), batch);
      batch = {};
      size = 0;
    };
    await redis.del(keys.votes(pollId));
    for await (const v of Vote.find({ poll: poll._id }, { user: 1, option: 1 }).lean().cursor()) {
      const option = v.option.toString();
      batch[v.user.toString()] = option;
      counts.set(option, (counts.get(option) ?? 0) + 1);
      if (++size >= 1000) await flush();
    }
    await flush();
    await writeLiveState(poll, counts);
    console.log(`Rebuilt live state of poll ${pollId} from MongoDB`);
    return 'ready';
  } finally {
    await redis.del(keys.hydrateLock(pollId));
  }
}

/** Parses HGETALL replies of meta and counts into a live state, or null. */
function parseLive(meta, counts, now = Date.now()) {
  if (!meta?.status) return null;
  const endsAt = Number(meta.endsAt);
  const status = meta.status === 'terminated' ? 'terminated' : now >= endsAt ? 'ended' : 'open';
  return {
    status,
    endsAt: new Date(endsAt),
    version: Number(meta.version),
    terminatedAt: meta.terminatedAt ? new Date(Number(meta.terminatedAt)) : null,
    options: JSON.parse(meta.options).map((o) => ({ ...o, votes: Number(counts?.[o.id] ?? 0) })),
  };
}

/** Live state of several polls in one round trip: array of state | null. */
export async function readLive(pollIds) {
  if (!pollIds.length) return [];
  const pipe = redis.pipeline();
  for (const id of pollIds) {
    pipe.hgetall(keys.meta(id));
    pipe.hgetall(keys.counts(id));
  }
  const replies = await pipe.exec();
  const now = Date.now();
  return pollIds.map((_, i) => {
    const [[e1, meta], [e2, counts]] = [replies[2 * i], replies[2 * i + 1]];
    if (e1 || e2) throw e1 ?? e2;
    return parseLive(meta, counts, now);
  });
}

/** The viewer-independent results of a poll from its live state. */
export function liveResults(pollId, live) {
  const { totalVotes, options } = summarizeOptions(live.options);
  return { id: pollId, version: live.version, status: live.status, endsAt: live.endsAt, totalVotes, options };
}

/** Overwrites the changing parts of a poll's JSON (from MongoDB) with its live state. */
export function applyLive(json, live) {
  if (!live) return json;
  const { totalVotes, options } = summarizeOptions(live.options);
  return {
    ...json,
    status: live.status,
    version: live.version,
    terminatedAt: live.terminatedAt ?? json.terminatedAt,
    totalVotes,
    options,
  };
}

/** For each poll id: the option this user voted for, from Redis (undefined = not live). */
export async function votedOptions(pollIds, userId) {
  if (!pollIds.length) return new Map();
  const pipe = redis.pipeline();
  for (const id of pollIds) {
    pipe.exists(keys.meta(id));
    pipe.hget(keys.votes(id), userId);
  }
  const replies = await pipe.exec();
  const result = new Map();
  pollIds.forEach((id, i) => {
    const [[, live], [, option]] = [replies[2 * i], replies[2 * i + 1]];
    if (live) result.set(id, option ?? null);
  });
  return result;
}

const closedMessage = (status) => `Poll is ${status}; voting is closed`;

/** Runs a script; when the poll is not in Redis yet, loads it and runs it once more. */
async function runLive(pollId, run) {
  for (let attempt = 0; ; attempt++) {
    const reply = await run();
    if (reply[0] !== -1 || attempt > 0) return reply;
    const state = await ensureLive(pollId);
    if (state === 'missing') throw new HttpError(404, 'Poll not found');
    if (state !== 'ready') return [-2, state];
  }
}

/** Redis/connection failures become 503 so clients can retry. */
async function guard(fn, unavailable) {
  try {
    return await fn();
  } catch (err) {
    if (err instanceof HttpError) throw err;
    console.error(`${unavailable}:`, err.message);
    throw new HttpError(503, unavailable);
  }
}

/**
 * Records one vote atomically in Redis: still open? option exists? first vote
 * of this user? -> count it and queue it for MongoDB. Returns the new version.
 */
export function castVote(pollId, userId, optionId) {
  return guard(async () => {
    const reply = await runLive(pollId, () =>
      redis.castVote(keys.meta(pollId), keys.votes(pollId), keys.counts(pollId), keys.stream(pollId), userId, optionId),
    );
    switch (reply[0]) {
      case -2: throw new HttpError(409, closedMessage(reply[1]));
      case -3: throw new HttpError(409, 'You have already voted on this poll');
      case -4: throw new HttpError(400, 'Unknown option for this poll');
      default: return { version: reply[0] };
    }
  }, 'Voting is temporarily unavailable');
}

/** Ends an open poll early in Redis (creator only). Returns { version, terminatedAt }. */
export function terminateLive(pollId, userId) {
  return guard(async () => {
    const reply = await runLive(pollId, () => redis.terminatePoll(keys.meta(pollId), userId));
    switch (reply[0]) {
      case -2: throw new HttpError(409, `Poll is already ${reply[1]}`);
      case -5: throw new HttpError(403, 'Only the poll creator can terminate it');
      default: return { version: reply[0], terminatedAt: new Date(Number(reply[1])) };
    }
  }, 'Terminating is temporarily unavailable');
}
