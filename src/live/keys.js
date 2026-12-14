/**
 * Redis key names. The poll id is inside {braces}: a Redis Cluster "hash tag",
 * so all keys of one poll live on the same shard and a Lua script may use them
 * together. Different polls spread over all shards.
 */
export const keys = {
  meta: (id) => `poll:{${id}}:meta`, // hash: status, endsAt, version, createdBy, terminatedAt, options (JSON)
  counts: (id) => `poll:{${id}}:counts`, // hash: optionId -> votes
  votes: (id) => `poll:{${id}}:votes`, // hash: userId -> optionId (one vote per user)
  stream: (id) => `poll:{${id}}:stream`, // stream of vote events, drained into MongoDB
  hydrateLock: (id) => `poll:{${id}}:hydrating`,
  all: (id) => [keys.meta(id), keys.counts(id), keys.votes(id), keys.stream(id)],
};

/** Sorted set of polls whose votes still have to be written to MongoDB (score = endsAt). */
export const ACTIVE_POLLS = 'polls:active';
/** Pub/Sub channel for changes every instance must see at once (e.g. terminate). */
export const EVENTS_CHANNEL = 'poll-events';
/** Consumer group that drains vote streams into MongoDB. */
export const FLUSH_GROUP = 'mongo-flusher';
