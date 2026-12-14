import { Router } from 'express';
import mongoose from 'mongoose';
import { Poll, POLL_LIMITS } from '../models/poll.model.js';
import { Vote } from '../models/vote.model.js';
import { requireAuth } from '../middleware/auth.middleware.js';
import { getResults, broadcastPollChanged, OPEN_TTL_MS, CLOSED_TTL_MS } from '../cache/results-cache.js';
import {
  initLivePoll, readLive, applyLive, votedOptions, castVote, terminateLive,
} from '../live/poll-live.js';

export const pollRouter = Router();

// Every poll endpoint needs a logged-in user.
pollRouter.use(requireAuth);

const CREATOR_FIELDS = 'nickname';

function validatePoll(body) {
  const errors = {};
  const PL = POLL_LIMITS;

  const question = typeof body?.question === 'string' ? body.question.trim() : '';
  if (!question) errors.question = 'Question is required';
  else if (question.length > PL.questionMax) {
    errors.question = `Question must be at most ${PL.questionMax} characters`;
  }

  const rawOptions = Array.isArray(body?.options) ? body.options : null;
  const options = (rawOptions ?? []).map((o) => (typeof o === 'string' ? o.trim() : ''));
  if (!rawOptions || options.length < PL.minOptions || options.length > PL.maxOptions) {
    errors.options = `Provide ${PL.minOptions}-${PL.maxOptions} options`;
  } else if (options.some((o) => !o)) {
    errors.options = 'Options cannot be empty';
  } else if (options.some((o) => o.length > PL.optionMax)) {
    errors.options = `Each option must be at most ${PL.optionMax} characters`;
  } else if (new Set(options.map((o) => o.toLowerCase())).size !== options.length) {
    errors.options = 'Options must be different from each other';
  }

  const durationMinutes = body?.durationMinutes;
  if (
    !Number.isInteger(durationMinutes) ||
    durationMinutes < PL.minDurationMinutes ||
    durationMinutes > PL.maxDurationMinutes
  ) {
    errors.durationMinutes =
      `Duration must be a whole number of minutes between ${PL.minDurationMinutes} and ${PL.maxDurationMinutes}`;
  }

  return { errors, value: { question, options, durationMinutes } };
}

/**
 * Poll JSON plus what the requesting user may do with it:
 * viewer = { isCreator, votedOptionId }
 * The MongoDB document gives question, options and creator; the live state in
 * Redis (when present) gives the current status, version and counts.
 */
function toResponse(poll, userId, votedOptionId, live) {
  const json = applyLive(poll.toJSON(), live);
  json.viewer = {
    isCreator: json.createdBy?.id === userId,
    votedOptionId: votedOptionId ?? null,
  };
  return json;
}

let lastRedisErrorLog = 0;
function logRedisFallback(err) {
  if (Date.now() - lastRedisErrorLog > 5000) {
    lastRedisErrorLog = Date.now();
    console.error('Redis unavailable, using MongoDB data:', err.message);
  }
}

/** Live state for each poll (null = not in Redis, or Redis unreachable). */
async function liveFor(polls) {
  try {
    return await readLive(polls.map((p) => p.id));
  } catch (err) {
    logRedisFallback(err);
    return polls.map(() => null);
  }
}

/** pollId -> option the user voted for (or null). Redis for live polls, MongoDB for the rest. */
async function viewerVotes(polls, userId) {
  const ids = polls.map((p) => p.id);
  let result = new Map();
  try {
    result = await votedOptions(ids, userId);
  } catch (err) {
    logRedisFallback(err);
  }
  const missing = ids.filter((id) => !result.has(id));
  if (missing.length) {
    const votes = await Vote.find({ user: userId, poll: { $in: missing } });
    for (const id of missing) result.set(id, null);
    for (const v of votes) result.set(v.poll.toString(), v.option.toString());
  }
  return result;
}

/** Full responses for polls loaded from MongoDB. */
async function respondFor(polls, userId) {
  const [lives, votes] = await Promise.all([liveFor(polls), viewerVotes(polls, userId)]);
  return polls.map((p, i) => toResponse(p, userId, votes.get(p.id), lives[i]));
}

/** Loads a poll by id (with creator nickname) or sends 404. */
async function findPollOr404(id, res) {
  const poll = mongoose.isValidObjectId(id)
    ? await Poll.findById(id).populate('createdBy', CREATOR_FIELDS)
    : null;
  if (!poll) res.status(404).json({ message: 'Poll not found' });
  return poll;
}

/**
 * POST /api/polls
 * body: { question, durationMinutes, options: string[] }
 */
pollRouter.post('/', async (req, res) => {
  const { errors, value } = validatePoll(req.body);
  if (Object.keys(errors).length) {
    return res.status(400).json({ message: 'Validation failed', errors });
  }

  const poll = await Poll.create({
    question: value.question,
    options: value.options.map((text) => ({ text })),
    durationMinutes: value.durationMinutes, // createdAt and endsAt are set by the model
    createdBy: req.userId,
  });
  await poll.populate('createdBy', CREATOR_FIELDS);

  // Set up its live state in Redis. If that fails the poll still exists, and
  // its live state is rebuilt from MongoDB on first use.
  await initLivePoll(poll).catch((err) => console.error(`Live state for poll ${poll.id} failed:`, err.message));

  return res.status(201).json({ poll: toResponse(poll, req.userId, null, null) });
});

/** GET /api/polls  – newest first */
pollRouter.get('/', async (req, res) => {
  const polls = await Poll.find().sort({ createdAt: -1 }).limit(100).populate('createdBy', CREATOR_FIELDS);
  return res.json({ polls: await respondFor(polls, req.userId) });
});

/** GET /api/polls/:id */
pollRouter.get('/:id', async (req, res) => {
  const poll = await findPollOr404(req.params.id, res);
  if (!poll) return undefined;
  const [json] = await respondFor([poll], req.userId);
  return res.json({ poll: json });
});

/**
 * GET /api/polls/:id/results
 * The part of a poll that is identical for every viewer: status, counts and
 * percentages. No per-user data, so it is served from a short-lived shared
 * cache, and repeated requests with a matching ETag get an empty 304.
 */
pollRouter.get('/:id/results', async (req, res) => {
  if (!mongoose.isValidObjectId(req.params.id)) {
    return res.status(404).json({ message: 'Poll not found' });
  }
  // Normalise so "ABC…" and "abc…" share one cache entry.
  const results = await getResults(req.params.id.toLowerCase());
  if (!results) return res.status(404).json({ message: 'Poll not found' });

  const open = results.status === 'open';
  const maxAge = Math.floor((open ? OPEN_TTL_MS : CLOSED_TTL_MS) / 1000);
  // "private": the response is behind auth, so only the user's browser may keep it.
  res.set('Cache-Control', `private, max-age=${maxAge}`);
  res.set('ETag', `W/"${results.version}-${results.status}"`);
  if (req.fresh) return res.status(304).end();

  return res.json({ results });
});

/**
 * POST /api/polls/:id/vote
 * body: { optionId }
 * One vote per user per poll; only while the poll is open. Votes are final.
 *
 * The vote is checked, recorded and counted by one atomic Lua script in Redis
 * (see live/scripts.js). MongoDB is not written here: the vote flusher copies
 * the vote and the counts there in the background, in batches.
 */
pollRouter.post('/:id/vote', async (req, res) => {
  const pollId = String(req.params.id).toLowerCase();
  if (!mongoose.isValidObjectId(pollId)) {
    return res.status(404).json({ message: 'Poll not found' });
  }
  const optionId = typeof req.body?.optionId === 'string' ? req.body.optionId.toLowerCase() : '';
  if (!mongoose.isValidObjectId(optionId)) {
    return res.status(400).json({ message: 'Unknown option for this poll' });
  }

  // Throws HttpError 404 / 400 / 409 / 503, turned into a response by app.js.
  await castVote(pollId, req.userId, optionId);

  const poll = await Poll.findById(pollId).populate('createdBy', CREATOR_FIELDS);
  const [live] = await liveFor([poll]);
  return res.status(201).json({ poll: toResponse(poll, req.userId, optionId, live) });
});

/**
 * POST /api/polls/:id/terminate
 * Ends an open poll early. Only its creator may do this.
 */
pollRouter.post('/:id/terminate', async (req, res) => {
  const poll = await findPollOr404(req.params.id, res);
  if (!poll) return undefined;

  if (poll.createdBy?.id !== req.userId) {
    return res.status(403).json({ message: 'Only the poll creator can terminate it' });
  }

  // Redis decides (atomically: still open? this user's poll?), so a terminate
  // can never race with votes counted there.
  const { version, terminatedAt } = await terminateLive(poll.id, req.userId);

  // Rare and final: store it in MongoDB right away (the flusher would also do
  // it when finalizing) and drop cached results on every instance.
  await Poll.updateOne(
    { _id: poll._id, createdBy: req.userId },
    { $set: { status: 'terminated', terminatedAt }, $max: { version } },
  );
  await broadcastPollChanged(poll.id);

  const updated = await Poll.findById(poll._id).populate('createdBy', CREATOR_FIELDS);
  const [json] = await respondFor([updated], req.userId);
  return res.json({ poll: json });
});
