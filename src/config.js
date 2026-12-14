import 'dotenv/config';

const required = (name, fallback) => {
  const value = process.env[name] ?? fallback;
  if (value === undefined || value === '') {
    throw new Error(`Missing required environment variable: ${name}`);
  }
  return value;
};

export const config = {
  port: Number(process.env.PORT ?? 3000),
  mongoUri: required('MONGO_URI', 'mongodb://127.0.0.1:27017/auth_app'),
  jwtSecret: required('JWT_SECRET'),
  jwtExpiresIn: process.env.JWT_EXPIRES_IN ?? '1h',
  corsOrigins: (process.env.CORS_ORIGINS ?? 'https://localhost:4200')
    .split(',')
    .map((o) => o.trim())
    .filter(Boolean),
  redisUrl: required('REDIS_URL', 'redis://127.0.0.1:6379'),
  // Each instance runs the vote flusher (Redis stream -> MongoDB) unless "off".
  voteFlusher: (process.env.VOTE_FLUSHER ?? 'on') !== 'off',
  sslKeyPath: process.env.SSL_KEY_PATH,
  sslCertPath: process.env.SSL_CERT_PATH,
};
