import os from 'node:os';
import Redis from 'ioredis';
import { config } from './config.js';
import { VOTE_SCRIPT, TERMINATE_SCRIPT } from './live/scripts.js';

/**
 * Redis connections:
 *  - redis: commands and Lua scripts. Fails fast while Redis is unreachable
 *    (one retry), so request handlers can answer 503 instead of hanging.
 *  - subscriber: Pub/Sub only (a subscribed connection cannot run commands).
 */
const options = {
  maxRetriesPerRequest: 1,
  enableOfflineQueue: true,
  lazyConnect: true,
};

export const redis = new Redis(config.redisUrl, options);
export const subscriber = new Redis(config.redisUrl, options);

// Lua scripts run atomically inside Redis; ioredis sends them by SHA (EVALSHA).
redis.defineCommand('castVote', { numberOfKeys: 4, lua: VOTE_SCRIPT });
redis.defineCommand('terminatePoll', { numberOfKeys: 1, lua: TERMINATE_SCRIPT });

/** Unique name of this process inside the vote stream consumer group. */
export const consumerName = `${os.hostname()}-${process.pid}`;

let lastErrorLog = 0;
for (const [name, conn] of [['redis', redis], ['subscriber', subscriber]]) {
  conn.on('error', (err) => {
    // ioredis reconnects by itself; log at most every 5 s.
    if (Date.now() - lastErrorLog > 5000) {
      lastErrorLog = Date.now();
      console.error(`Redis (${name}) error: ${err.message}`);
    }
  });
}

export async function connectRedis() {
  await Promise.all([redis.connect(), subscriber.connect()]);
  await redis.ping();
}

export async function disconnectRedis() {
  await Promise.allSettled([redis.quit(), subscriber.quit()]);
}

/** Error that the HTTP layer turns into a response with this status. */
export class HttpError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}
