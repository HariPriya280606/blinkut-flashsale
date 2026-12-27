const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const express = require('express');
const cors = require('cors');
const yaml = require('js-yaml');
const swaggerUi = require('swagger-ui-express');
const { v4: uuidv4 } = require('uuid');
const {
  envString,
  envInt,
  envBool,
  createLogger,
  createMetrics,
  createRedisClient,
  checkRedis,
  signToken,
  verifyToken,
  extractBearerToken,
  verifyWebhookSignature,
  correlationMiddleware,
  requestLoggingMiddleware,
  createErrorHandler,
  asyncHandler,
  fetchWithTimeout,
} = require('@blinkut/shared');
const {
  createRateLimiter,
  createWaitingRoom,
  createBackpressureMiddleware,
} = require('./spikeProtection');

const SERVICE_NAME = 'api-gateway';
const PORT = envInt('API_GATEWAY_PORT', 3000);
const CATALOG_URL = envString('CATALOG_SERVICE_URL', 'http://localhost:3001');
const INVENTORY_URL = envString('INVENTORY_SERVICE_URL', 'http://localhost:3002');
const CHECKOUT_URL = envString('CHECKOUT_SERVICE_URL', 'http://localhost:3003');
const PAYMENT_URL = envString('PAYMENT_SERVICE_URL', 'http://localhost:3004');
const NOTIFICATION_URL = envString('NOTIFICATION_WORKER_URL', 'http://localhost:3005');
const AIOPS_URL = envString('AIOPS_SERVICE_URL', 'http://localhost:3006');
const INTERNAL_API_KEY = envString('INTERNAL_API_KEY', 'blinkut_internal_service_key_2026');
const WEBHOOK_SECRET = envString('PAYMENT_WEBHOOK_SECRET', 'whsec_aiopen_r2_test');
const WEBHOOK_TOLERANCE_SECONDS = envInt('WEBHOOK_TOLERANCE_SECONDS', 300);
const ENABLE_EVAL_ENDPOINTS = envBool('ENABLE_EVAL_ENDPOINTS', false);
const DOWNSTREAM_TIMEOUT_MS = envInt('DOWNSTREAM_TIMEOUT_MS', 8000);

const logger = createLogger(SERVICE_NAME);
const metrics = createMetrics(SERVICE_NAME);
const redis = createRedisClient(logger);

const loadShedTotal = new metrics.client.Counter({
  name: 'gateway_load_shed_total',
  help: 'Requests rejected with 429 due to rate limiting, waiting room, or backpressure',
  labelNames: ['reason'],
  registers: [metrics.register],
});

const webhookVerificationTotal = new metrics.client.Counter({
  name: 'gateway_webhook_verifications_total',
  help: 'Webhook HMAC-SHA256 verification attempts',
  labelNames: ['outcome'],
  registers: [metrics.register],
});

const gatewayMetrics = { ...metrics, loadShedTotal };

function internalHeaders(req, extra = {}) {
  const headers = {
    'Content-Type': 'application/json',
    'x-internal-api-key': INTERNAL_API_KEY,
    'x-correlation-id': req.correlationId || '',
    ...extra,
  };
  if (req.user?.sub) {
    headers['x-user-id'] = String(req.user.sub);
    headers['x-user-role'] = String(req.user.role || 'user');
  }
  return headers;
}

function requireAuth(req, res, next) {
  const token = extractBearerToken(req.headers.authorization);
  if (!token) {
    return res.status(401).json({ error: 'Authorization Bearer token required', code: 'UNAUTHORIZED' });
  }
  try {
    req.user = verifyToken(token);
    return next();
  } catch (err) {
    return res.status(401).json({ error: 'Invalid or expired token', code: 'INVALID_TOKEN', detail: err.message });
  }
}

const app = express();
app.use(cors());
app.use(correlationMiddleware);
app.use(metrics.middleware);
app.use(requestLoggingMiddleware(logger));

// Capture raw body for exact HMAC-SHA256 signature verification on payment webhooks!
app.use(
  express.json({
    limit: '1mb',
    verify: (req, _res, buf) => {
      req.rawBody = buf;
    },
  })
);

// Global in-flight backpressure middleware
app.use(
  createBackpressureMiddleware({
    maxInflight: envInt('GATEWAY_MAX_INFLIGHT', 250),
    metrics: gatewayMetrics,
  })
);

const globalRateLimit = createRateLimiter({
  redis,
  keyPrefix: 'rl:global',
  windowSeconds: envInt('RATE_LIMIT_WINDOW_SECONDS', 1),
  maxRequests: envInt('RATE_LIMIT_MAX_REQUESTS', 500),
  metrics: gatewayMetrics,
  logger,
});

const reserveRateLimit = createRateLimiter({
  redis,
  keyPrefix: 'rl:reserve',
  windowSeconds: envInt('RATE_LIMIT_WINDOW_SECONDS', 1),
  maxRequests: envInt('RESERVE_RATE_LIMIT_MAX', 300),
  metrics: gatewayMetrics,
  logger,
});

const waitingRoom = createWaitingRoom({
  redis,
  enabled: envBool('WAITING_ROOM_ENABLED', true),
  maxConcurrent: envInt('WAITING_ROOM_MAX_CONCURRENT', 150),
  permitTtlSeconds: envInt('WAITING_ROOM_PERMIT_TTL_SECONDS', 15),
  metrics: gatewayMetrics,
  logger,
});

// =============================================================================
// Health, Readiness, Metrics & OpenAPI Docs
// =============================================================================

app.get('/health', (_req, res) => {
  res.json({
    status: 'ok',
    service: SERVICE_NAME,
    eval_endpoints_enabled: ENABLE_EVAL_ENDPOINTS,
    timestamp: new Date().toISOString(),
  });
});

app.get('/ready', asyncHandler(async (_req, res) => {
  let redisOk = false;
  try {
    redisOk = await checkRedis(redis);
  } catch {
    redisOk = false;
  }
  res.json({ status: 'ready', service: SERVICE_NAME, redis: redisOk });
}));

app.get('/metrics', metrics.metricsHandler);

// Load OpenAPI spec (supports both container path and monorepo path)
function loadOpenApiSpec() {
  const candidates = [
    path.resolve(process.cwd(), 'docs/openapi.yaml'),
    path.resolve(__dirname, '../../../docs/openapi.yaml'),
  ];
  for (const file of candidates) {
    if (fs.existsSync(file)) {
      return yaml.load(fs.readFileSync(file, 'utf8'));
    }
  }
  return { openapi: '3.0.3', info: { title: 'Blinkut Flash Sale API', version: '1.0.0' }, paths: {} };
}

const openApiSpec = loadOpenApiSpec();
app.get('/api/openapi.json', (_req, res) => res.json(openApiSpec));
app.use('/api/docs', swaggerUi.serve, swaggerUi.setup(openApiSpec, { customSiteTitle: 'Blinkut Flash Sale API Docs' }));

// =============================================================================
// Authentication helper for React frontend demo users
// =============================================================================

app.post('/api/auth/guest', (req, res) => {
  const requestedName = String(req.body?.name || '').trim();
  const userId = `user_${uuidv4().slice(0, 8)}`;
  const token = signToken({ sub: userId, role: 'user', name: requestedName || `Shopper ${userId}` });
  res.status(201).json({
    user: { id: userId, name: requestedName || `Shopper ${userId}` },
    token,
  });
});

// =============================================================================
// Catalog Endpoints (public, Redis cached, graceful degradation)
// =============================================================================

app.get('/api/stores', globalRateLimit, asyncHandler(async (req, res) => {
  const qs = new URLSearchParams(req.query).toString();
  const resp = await fetchWithTimeout(`${CATALOG_URL}/stores${qs ? `?${qs}` : ''}`, {}, 4000);
  const data = await resp.json();
  res.status(resp.status).json(data);
}));

// MANDATORY CONTRACT: GET /api/stores/:storeId/products
app.get('/api/stores/:storeId/products', globalRateLimit, asyncHandler(async (req, res) => {
  try {
    const resp = await fetchWithTimeout(
      `${CATALOG_URL}/stores/${encodeURIComponent(req.params.storeId)}/products`,
      { headers: { 'x-correlation-id': req.correlationId } },
      4000
    );
    const data = await resp.json();
    return res.status(resp.status).json(data);
  } catch (err) {
    logger.error({ storeId: req.params.storeId, err: err.message }, 'Catalog service request failed');
    res.setHeader('Retry-After', '2');
    return res.status(503).json({ error: 'Catalog temporarily unavailable', code: 'CATALOG_UNAVAILABLE' });
  }
}));

app.get('/api/waiting-room/status', asyncHandler(async (req, res) => {
  const storeId = String(req.query.store_id || 'store_1');
  const productId = String(req.query.product_id || 'product_1');
  const status = await waitingRoom.getStatus(`${storeId}:${productId}`);
  res.json(status);
}));

// =============================================================================
// MANDATORY CONTRACT: POST /api/cart/reserve
// =============================================================================

app.post(
  '/api/cart/reserve',
  requireAuth,
  reserveRateLimit,
  waitingRoom.middleware,
  asyncHandler(async (req, res) => {
    const { store_id, product_id, qty = 1 } = req.body || {};
    if (!store_id || !product_id) {
      return res.status(400).json({ error: 'store_id and product_id are required', code: 'VALIDATION_ERROR' });
    }

    try {
      const resp = await fetchWithTimeout(
        `${INVENTORY_URL}/internal/reserve`,
        {
          method: 'POST',
          headers: internalHeaders(req),
          body: JSON.stringify({
            store_id,
            product_id,
            qty: Number(qty),
            user_id: req.user.sub,
            idempotency_key: req.headers['idempotency-key'] || undefined,
          }),
        },
        DOWNSTREAM_TIMEOUT_MS
      );
      const data = await resp.json();
      return res.status(resp.status).json(data);
    } catch (err) {
      if (err.name === 'AbortError') {
        loadShedTotal.inc({ reason: 'inventory_timeout' });
        res.setHeader('Retry-After', '2');
        return res.status(429).json({ error: 'Inventory service overloaded — please retry', code: 'LOAD_SHEDDING' });
      }
      throw err;
    }
  })
);

// =============================================================================
// MANDATORY CONTRACT: POST /api/checkout (requires Idempotency-Key header)
// =============================================================================

app.post('/api/checkout', requireAuth, globalRateLimit, asyncHandler(async (req, res) => {
  const idempotencyKey = req.headers['idempotency-key'];
  if (!idempotencyKey || !String(idempotencyKey).trim()) {
    return res.status(400).json({ error: 'Idempotency-Key header is required', code: 'MISSING_IDEMPOTENCY_KEY' });
  }
  const { reservation_id } = req.body || {};
  if (!reservation_id) {
    return res.status(400).json({ error: 'reservation_id is required', code: 'VALIDATION_ERROR' });
  }

  const extraHeaders = {
    'idempotency-key': String(idempotencyKey).trim(),
  };
  if (req.headers['x-mock-payment']) {
    extraHeaders['x-mock-payment'] = String(req.headers['x-mock-payment']);
  }

  const resp = await fetchWithTimeout(
    `${CHECKOUT_URL}/internal/checkout`,
    {
      method: 'POST',
      headers: internalHeaders(req, extraHeaders),
      body: JSON.stringify({ reservation_id }),
    },
    DOWNSTREAM_TIMEOUT_MS
  );
  const data = await resp.json();
  return res.status(resp.status).json(data);
}));

// =============================================================================
// MANDATORY CONTRACT: POST /api/payments/webhook
// X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256>
// Signed message: <t>.<raw request body>
// Secret: PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test
// =============================================================================

app.post('/api/payments/webhook', asyncHandler(async (req, res) => {
  const signatureHeader = req.headers['x-signature'];
  const rawBody = req.rawBody ? req.rawBody : Buffer.from(JSON.stringify(req.body || {}), 'utf8');

  const verification = verifyWebhookSignature({
    rawBody,
    headerValue: signatureHeader,
    secret: WEBHOOK_SECRET,
    toleranceSeconds: WEBHOOK_TOLERANCE_SECONDS,
  });

  if (!verification.valid) {
    webhookVerificationTotal.inc({ outcome: verification.reason });
    logger.warn({ reason: verification.reason }, 'Payment webhook signature verification failed');
    return res.status(401).json({ error: 'Invalid webhook signature', code: verification.reason });
  }

  webhookVerificationTotal.inc({ outcome: 'valid' });

  const body = req.body || {};
  const webhookKey =
    body.event_id ||
    crypto.createHash('sha256').update(rawBody).digest('hex');

  // Record & deduplicate webhook in Payment Service (best-effort; Checkout also guards idempotently)
  const rawEvent = String(body.event || body.type || body.event_type || body.status || '').toLowerCase();
  const normalizedEventType = rawEvent.includes('fail') || rawEvent.includes('decline') ? 'PaymentFailed' : 'PaymentSucceeded';

  try {
    await fetchWithTimeout(
      `${PAYMENT_URL}/internal/webhooks/record`,
      {
        method: 'POST',
        headers: internalHeaders(req),
        body: JSON.stringify({
          webhook_key: webhookKey,
          order_id: body.order_id,
          payment_id: body.payment_id,
          event_type: normalizedEventType,
          signature: signatureHeader,
          payload: body,
        }),
      },
      4000
    );
  } catch (err) {
    logger.warn({ err: err.message }, 'Could not persist webhook audit log in payment-service');
  }

  // Forward verified webhook payload to Checkout Service Saga handler
  const resp = await fetchWithTimeout(
    `${CHECKOUT_URL}/internal/webhooks/payment`,
    {
      method: 'POST',
      headers: internalHeaders(req),
      body: JSON.stringify(body),
    },
    DOWNSTREAM_TIMEOUT_MS
  );
  const data = await resp.json();
  return res.status(resp.status).json(data);
}));

// =============================================================================
// MANDATORY CONTRACT: GET /api/orders/:id
// =============================================================================

app.get('/api/orders/:id', requireAuth, globalRateLimit, asyncHandler(async (req, res) => {
  const resp = await fetchWithTimeout(
    `${CHECKOUT_URL}/internal/orders/${encodeURIComponent(req.params.id)}`,
    { headers: internalHeaders(req) },
    DOWNSTREAM_TIMEOUT_MS
  );
  const data = await resp.json();
  return res.status(resp.status).json(data);
}));

app.get('/api/orders', requireAuth, globalRateLimit, asyncHandler(async (req, res) => {
  const resp = await fetchWithTimeout(`${CHECKOUT_URL}/internal/orders`, { headers: internalHeaders(req) }, DOWNSTREAM_TIMEOUT_MS);
  const data = await resp.json();
  return res.status(resp.status).json(data);
}));

app.get('/api/notifications', requireAuth, asyncHandler(async (req, res) => {
  const resp = await fetchWithTimeout(`${NOTIFICATION_URL}/internal/notifications`, { headers: internalHeaders(req) }, 4000);
  const data = await resp.json();
  return res.status(resp.status).json(data);
}));

// Live zero-oversell audit endpoint
app.get('/api/audit/oversell', asyncHandler(async (req, res) => {
  const resp = await fetchWithTimeout(`${INVENTORY_URL}/internal/audit/oversell`, { headers: internalHeaders(req) }, 4000);
  const data = await resp.json();
  return res.status(resp.status).json(data);
}));

// AI Ops Assistant query endpoint
app.post('/api/aiops/ask', asyncHandler(async (req, res) => {
  const resp = await fetchWithTimeout(
    `${AIOPS_URL}/ask`,
    {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'x-correlation-id': req.correlationId },
      body: JSON.stringify(req.body || {}),
    },
    15000
  );
  const data = await resp.json();
  return res.status(resp.status).json(data);
}));

// =============================================================================
// MANDATORY AUTOMATED EVALUATION HOOK: POST /api/eval/setup
// Strictly gated behind ENABLE_EVAL_ENDPOINTS=true
// =============================================================================

app.post('/api/eval/setup', asyncHandler(async (req, res) => {
  if (!ENABLE_EVAL_ENDPOINTS) {
    return res.status(404).json({ error: 'Evaluation endpoints are disabled', code: 'EVAL_DISABLED' });
  }

  const { store_id = 'store_1', product_id = 'product_1', stock = 10, users = 5 } = req.body || {};
  const stockNum = Number(stock);
  const userCount = Number(users);

  if (!Number.isInteger(stockNum) || stockNum < 0) {
    return res.status(400).json({ error: 'stock must be a non-negative integer' });
  }
  if (!Number.isInteger(userCount) || userCount < 1 || userCount > 5000) {
    return res.status(400).json({ error: 'users must be an integer between 1 and 5000' });
  }

  // 1. Reset inventory stock & CQRS read model deterministically
  const invResp = await fetchWithTimeout(
    `${INVENTORY_URL}/internal/eval/reset`,
    {
      method: 'POST',
      headers: internalHeaders(req),
      body: JSON.stringify({ store_id, product_id, stock: stockNum }),
    },
    DOWNSTREAM_TIMEOUT_MS
  );
  if (!invResp.ok) {
    const errText = await invResp.text();
    return res.status(invResp.status).json({ error: `Failed to reset eval inventory: ${errText}` });
  }

  // 2. Invalidate catalog cache so UI & GET /products reflect exact reset stock immediately
  await fetchWithTimeout(
    `${CATALOG_URL}/internal/cache/invalidate`,
    {
      method: 'POST',
      headers: internalHeaders(req),
      body: JSON.stringify({ store_id }),
    },
    3000
  ).catch(() => {});

  // 3. Mint JWTs for the requested evaluation users
  const batchTag = uuidv4().slice(0, 6);
  const userList = [];
  for (let i = 1; i <= userCount; i++) {
    const id = `eval_user_${batchTag}_${i}`;
    const token = signToken({ sub: id, role: 'user', eval: true });
    userList.push({ id, token });
  }

  logger.info({ store_id, product_id, stock: stockNum, users: userCount }, 'Eval setup completed');
  return res.status(200).json({ users: userList });
}));

app.use(createErrorHandler(logger));

const server = app.listen(PORT, () => {
  logger.info({ port: PORT, eval_enabled: ENABLE_EVAL_ENDPOINTS }, `${SERVICE_NAME} listening`);
});

async function shutdown() {
  logger.info('Shutting down api-gateway');
  server.close();
  redis.disconnect();
  process.exit(0);
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
