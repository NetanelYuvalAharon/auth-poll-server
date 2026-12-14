import https from 'node:https';
import mongoose from 'mongoose';
import { config } from './config.js';
import { createApp } from './app.js';
import { loadTlsOptions } from './tls.js';
import { connectRedis, disconnectRedis } from './redis.js';
import { startCacheSync } from './cache/results-cache.js';
import { startVoteFlusher, stopVoteFlusher } from './live/vote-flusher.js';

async function main() {
  await mongoose.connect(config.mongoUri);
  console.log(`Connected to MongoDB at ${config.mongoUri}`);

  await connectRedis();
  await startCacheSync();
  console.log(`Connected to Redis at ${config.redisUrl}`);
  if (config.voteFlusher) startVoteFlusher();

  const server = https.createServer(loadTlsOptions(config), createApp());
  server.listen(config.port, () => {
    console.log(`Auth API listening on https://localhost:${config.port}`);
  });

  const shutdown = async () => {
    server.close();
    // Finish the current flush so no batch is left half-written (it would be retried anyway).
    await stopVoteFlusher();
    await disconnectRedis();
    await mongoose.disconnect();
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch((err) => {
  console.error('Failed to start server:', err.message);
  process.exit(1);
});
