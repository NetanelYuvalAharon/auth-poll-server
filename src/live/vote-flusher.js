import mongoose from 'mongoose';
import { redis, consumerName } from '../redis.js';
import { keys, ACTIVE_POLLS, FLUSH_GROUP } from './keys.js';
import { Poll } from '../models/poll.model.js';
import { Vote } from '../models/vote.model.js';

/**
 * Drains vote events from Redis into MongoDB, in the background.
 *
 * Every instance runs one flusher. All of them read each poll's stream through
 * the same consumer group, so Redis hands every event to exactly one of them.
 * An event is acknowledged (XACK) only after MongoDB has stored it; events of a
 * crashed instance are taken over (XAUTOCLAIM) after CLAIM_IDLE_MS.
 *
 * Every MongoDB write is safe to repeat:
 *   - Vote documents: duplicates are rejected by the unique (poll, user) index.
 *   - Counts: copied from Redis with $max while open (never goes backwards,
 *     even if two instances write out of order) and with $set when final.
 */

export const FLUSH_INTERVAL_MS = 500;
const BATCH = 5000;
const MAX_BATCHES_PER_TICK = 20;
export const CLAIM_IDLE_MS = 30_000;
/** Redis keeps a finalized poll's live state this long, then MongoDB serves it. */
const CLOSED_KEEP_S = 3600;

export const flusherStats = { votesWritten: 0, duplicates: 0, countWrites: 0, finalized: 0 };

let timer = null;
let stopped = true;
let running = null;

const oid = (s) => new mongoose.Types.ObjectId(s);

/** Writes Vote documents for stream entries; duplicates (already written) are fine. */
async function writeVotes(pollId, entries) {
  const docs = entries.map(([, fields]) => {
    const f = {};
    for (let i = 0; i < fields.length; i += 2) f[fields[i]] = fields[i + 1];
    return { poll: oid(pollId), user: oid(f.u), option: oid(f.o), createdAt: new Date(Number(f.t)) };
  });
  try {
    const res = await Vote.collection.insertMany(docs, { ordered: false });
    flusherStats.votesWritten += res.insertedCount;
  } catch (err) {
    const writeErrors = err?.writeErrors ?? (err?.code === 11000 ? [err] : null);
    const allDuplicates = writeErrors && [].concat(writeErrors).every((e) => e.code === 11000);
    if (!allDuplicates) throw err;
    const dup = [].concat(writeErrors).length;
    flusherStats.duplicates += dup;
    flusherStats.votesWritten += docs.length - dup;
  }
}

/** Copies counts and version from Redis to MongoDB. final=true also copies the status, exactly. */
async function writeCounts(pollId, final) {
  const [[e1, meta], [e2, counts]] = await redis.pipeline().hgetall(keys.meta(pollId)).hgetall(keys.counts(pollId)).exec();
  if (e1 || e2) throw e1 ?? e2;
  if (!meta?.status) return;

  const values = { version: Number(meta.version) };
  JSON.parse(meta.options).forEach((o, i) => {
    values[`options.${i}.votes`] = Number(counts[o.id] ?? 0);
  });

  let update;
  if (final) {
    if (meta.status === 'terminated') {
      values.status = 'terminated';
      values.terminatedAt = new Date(Number(meta.terminatedAt));
    }
    update = { $set: values };
  } else {
    update = { $max: values };
  }
  await Poll.updateOne({ _id: oid(pollId) }, update);
  flusherStats.countWrites++;
}

async function flushPoll(pollId) {
  const stream = keys.stream(pollId);
  const meta = await redis.hmget(keys.meta(pollId), 'status', 'endsAt');
  if (!meta[0]) {
    // Live state is gone (expired or lost): nothing left to drain here.
    await redis.zrem(ACTIVE_POLLS, pollId);
    return;
  }
  // Checked BEFORE reading: once closed, no new events can be added, so an
  // empty read after this point really means "fully drained".
  const closed = meta[0] !== 'open' || Number(meta[1]) <= Date.now();

  let wrote = false;
  for (let i = 0; i < MAX_BATCHES_PER_TICK; i++) {
    // Events another (crashed) instance read but never acknowledged.
    const [, claimed = []] = await redis.xautoclaim(stream, FLUSH_GROUP, consumerName, CLAIM_IDLE_MS, '0-0', 'COUNT', BATCH);
    const fresh = await redis.xreadgroup('GROUP', FLUSH_GROUP, consumerName, 'COUNT', BATCH, 'STREAMS', stream, '>');
    const entries = [...claimed.filter(Boolean), ...(fresh?.[0]?.[1] ?? [])];
    if (!entries.length) break;

    await writeVotes(pollId, entries);
    await redis.xack(stream, FLUSH_GROUP, ...entries.map(([id]) => id));
    wrote = true;
    if (entries.length < BATCH) break;
  }

  if (wrote) await writeCounts(pollId, false);

  if (closed) {
    const [pending] = await redis.xpending(stream, FLUSH_GROUP);
    if (Number(pending) === 0 && !wrote) {
      await writeCounts(pollId, true);
      const multi = redis.multi();
      for (const key of keys.all(pollId)) multi.expire(key, CLOSED_KEEP_S);
      multi.zrem(ACTIVE_POLLS, pollId);
      await multi.exec();
      flusherStats.finalized++;
    }
  }
}

async function tick() {
  const pollIds = await redis.zrange(ACTIVE_POLLS, 0, -1);
  for (const pollId of pollIds) {
    if (stopped) return;
    try {
      await flushPoll(pollId);
    } catch (err) {
      // Unacknowledged events stay pending and are retried on a later tick.
      console.error(`Vote flusher: poll ${pollId}:`, err.message);
    }
  }
}

function schedule() {
  if (stopped) return;
  timer = setTimeout(async () => {
    running = tick().catch((err) => console.error('Vote flusher:', err.message));
    await running;
    running = null;
    schedule();
  }, FLUSH_INTERVAL_MS);
}

export function startVoteFlusher() {
  if (!stopped) return;
  stopped = false;
  schedule();
  console.log(`Vote flusher running as ${consumerName}`);
}

export async function stopVoteFlusher() {
  stopped = true;
  clearTimeout(timer);
  await running;
}
