const Redis = require('ioredis');
const { envString } = require('./config');

function createRedisClient(logger, options = {}) {
  const redisUrl = envString('REDIS_URL', 'redis://localhost:6379');
  const client = new Redis(redisUrl, {
    maxRetriesPerRequest: 2,
    enableReadyCheck: true,
    retryStrategy(times) {
      return Math.min(times * 100, 2000);
    },
    ...options,
  });

  client.on('error', (err) => {
    if (logger) {
      logger.warn({ err: err.message }, 'Redis connection error');
    }
  });

  client.on('connect', () => {
    if (logger) {
      logger.info('Redis connected');
    }
  });

  return client;
}

async function checkRedis(client) {
  const pong = await client.ping();
  return pong === 'PONG';
}

module.exports = {
  createRedisClient,
  checkRedis,
};
