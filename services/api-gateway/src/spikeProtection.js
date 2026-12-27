/**
 * Spike Protection utilities for API Gateway:
 * 1. Redis-backed sliding-window rate limiter (fail-open only on Redis outage with local fallback)
 * 2. Redis-backed flash-sale Waiting Room (admission control per store:product)
 * 3. In-flight concurrency backpressure / load shedding
 */

const SLIDING_WINDOW_LUA = `
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call('ZREMRANGEBYSCORE', key, 0, now - window)
local count = redis.call('ZCARD', key)
if count >= limit then
  local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
  local retry_after = 1
  if #oldest >= 2 then
    retry_after = math.max(1, math.ceil((tonumber(oldest[2]) + window - now) / 1000))
  end
  return {0, count, retry_after}
end
redis.call('ZADD', key, now, member)
redis.call('PEXPIRE', key, window)
return {1, count + 1, 0}
`;

function createLocalRateLimiter(windowMs, maxRequests) {
  const buckets = new Map();
  return function check(key) {
    const now = Date.now();
    const entry = buckets.get(key);
    if (!entry || now >= entry.resetAt) {
      buckets.set(key, { count: 1, resetAt: now + windowMs });
      return { allowed: true, count: 1, retryAfter: 0 };
    }
    if (entry.count >= maxRequests) {
      return {
        allowed: false,
        count: entry.count,
        retryAfter: Math.max(1, Math.ceil((entry.resetAt - now) / 1000)),
      };
    }
    entry.count += 1;
    return { allowed: true, count: entry.count, retryAfter: 0 };
  };
}

function createRateLimiter({ redis, keyPrefix, windowSeconds, maxRequests, metrics, logger }) {
  const windowMs = windowSeconds * 1000;
  const localFallback = createLocalRateLimiter(windowMs, maxRequests);

  return async function rateLimitMiddleware(req, res, next) {
    const identity = req.user?.sub || req.ip || 'anonymous';
    const key = `${keyPrefix}:${identity}`;
    const now = Date.now();
    const member = `${now}-${Math.random().toString(36).slice(2, 8)}`;

    let allowed = true;
    let retryAfter = 1;
    let count = 0;

    try {
      const result = await redis.eval(SLIDING_WINDOW_LUA, 1, key, now, windowMs, maxRequests, member);
      allowed = result[0] === 1;
      count = result[1];
      retryAfter = result[2] || 1;
    } catch (err) {
      logger.warn({ err: err.message }, 'Redis rate limiter unavailable; using local memory fallback');
      const fallback = localFallback(key);
      allowed = fallback.allowed;
      count = fallback.count;
      retryAfter = fallback.retryAfter;
    }

    res.setHeader('X-RateLimit-Limit', String(maxRequests));
    res.setHeader('X-RateLimit-Remaining', String(Math.max(0, maxRequests - count)));

    if (!allowed) {
      if (metrics) metrics.loadShedTotal.inc({ reason: 'rate_limit' });
      res.setHeader('Retry-After', String(retryAfter));
      return res.status(429).json({
        error: 'Too many requests — please retry shortly',
        code: 'RATE_LIMITED',
        retry_after_seconds: retryAfter,
      });
    }
    return next();
  };
}

/**
 * Flash-sale Waiting Room: limits concurrent reservation admissions per SKU
 * using Redis sorted-set active permits + queue position estimation.
 */
function createWaitingRoom({ redis, enabled, maxConcurrent, permitTtlSeconds, metrics, logger }) {
  const localActive = new Map();

  async function acquirePermit(skuKey, userId) {
    if (!enabled) return { admitted: true };
    const now = Date.now();
    const ttlMs = permitTtlSeconds * 1000;
    const permitsKey = `waiting_room:permits:${skuKey}`;
    const queueKey = `waiting_room:queue:${skuKey}`;

    try {
      await redis.zremrangebyscore(permitsKey, 0, now);
      const existingScore = await redis.zscore(permitsKey, userId);
      if (existingScore && Number(existingScore) > now) {
        return { admitted: true, reused_permit: true };
      }
      const activeCount = await redis.zcard(permitsKey);
      if (activeCount < maxConcurrent) {
        await redis
          .multi()
          .zadd(permitsKey, now + ttlMs, userId)
          .pexpire(permitsKey, ttlMs + 5000)
          .zrem(queueKey, userId)
          .exec();
        return { admitted: true, active: activeCount + 1 };
      }

      // Enqueue user and return deterministic queue position + Retry-After
      await redis
        .multi()
        .zadd(queueKey, 'NX', now, userId)
        .pexpire(queueKey, 60000)
        .exec();
      const rank = await redis.zrank(queueKey, userId);
      const queuePosition = rank !== null ? rank + 1 : 1;
      const retryAfter = Math.min(10, Math.max(1, Math.ceil(queuePosition / 25)));
      return { admitted: false, queue_position: queuePosition, retry_after_seconds: retryAfter };
    } catch (err) {
      logger.warn({ err: err.message }, 'Redis waiting room unavailable; using local permit counter');
      const count = localActive.get(skuKey) || 0;
      if (count >= maxConcurrent) {
        return { admitted: false, queue_position: count - maxConcurrent + 1, retry_after_seconds: 1 };
      }
      localActive.set(skuKey, count + 1);
      setTimeout(() => {
        const cur = localActive.get(skuKey) || 1;
        localActive.set(skuKey, Math.max(0, cur - 1));
      }, 2000).unref();
      return { admitted: true };
    }
  }

  async function releasePermit(skuKey, userId) {
    if (!enabled) return;
    try {
      await redis.zrem(`waiting_room:permits:${skuKey}`, userId);
    } catch {
      // ignore
    }
  }

  async function getStatus(skuKey) {
    try {
      const now = Date.now();
      await redis.zremrangebyscore(`waiting_room:permits:${skuKey}`, 0, now);
      const active = await redis.zcard(`waiting_room:permits:${skuKey}`);
      const queued = await redis.zcard(`waiting_room:queue:${skuKey}`);
      return { sku: skuKey, active_permits: active, max_concurrent: maxConcurrent, queued_users: queued };
    } catch {
      return { sku: skuKey, active_permits: 0, max_concurrent: maxConcurrent, queued_users: 0, degraded: true };
    }
  }

  function middleware(req, res, next) {
    const storeId = req.body?.store_id;
    const productId = req.body?.product_id;
    if (!enabled || !storeId || !productId) return next();

    const skuKey = `${storeId}:${productId}`;
    const userId = req.user?.sub || req.ip || 'anonymous';

    acquirePermit(skuKey, userId)
      .then((result) => {
        if (!result.admitted) {
          if (metrics) metrics.loadShedTotal.inc({ reason: 'waiting_room' });
          res.setHeader('Retry-After', String(result.retry_after_seconds));
          return res.status(429).json({
            error: 'High demand for this flash-sale item — you are in the waiting room',
            code: 'WAITING_ROOM',
            queue_position: result.queue_position,
            retry_after_seconds: result.retry_after_seconds,
          });
        }
        res.on('finish', () => {
          releasePermit(skuKey, userId).catch(() => {});
        });
        return next();
      })
      .catch(next);
  }

  return { middleware, acquirePermit, releasePermit, getStatus };
}

/**
 * In-flight concurrency backpressure / load shedding middleware.
 */
function createBackpressureMiddleware({ maxInflight, metrics }) {
  let inflight = 0;

  return function backpressureMiddleware(req, res, next) {
    if (req.path === '/health' || req.path === '/ready' || req.path === '/metrics' || req.path === '/api/payments/webhook') {
      return next();
    }
    if (inflight >= maxInflight) {
      if (metrics) metrics.loadShedTotal.inc({ reason: 'backpressure' });
      res.setHeader('Retry-After', '1');
      return res.status(429).json({
        error: 'Service temporarily overloaded — shedding load to stay responsive',
        code: 'LOAD_SHEDDING',
        retry_after_seconds: 1,
      });
    }
    inflight += 1;
    let released = false;
    const done = () => {
      if (released) return;
      released = true;
      inflight = Math.max(0, inflight - 1);
    };
    res.on('finish', done);
    res.on('close', done);
    return next();
  };
}

module.exports = {
  createRateLimiter,
  createWaitingRoom,
  createBackpressureMiddleware,
};
