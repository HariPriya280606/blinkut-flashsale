const express = require('express');
const {
  envInt,
  envBool,
  createLogger,
  createMetrics,
  createPool,
  checkDatabase,
  createKafkaClient,
  startOutboxPublisher,
  replayOutboxEvents,
  correlationMiddleware,
  requestLoggingMiddleware,
  createErrorHandler,
  asyncHandler,
  internalAuthMiddleware,
} = require('@blinkut/shared');
const {
  reserveStock,
  confirmReservation,
  releaseReservation,
  expireReservationsBatch,
  getReservationById,
  getStock,
  getOversellAudit,
  evalResetStock,
} = require('./inventoryRepo');

const SERVICE_NAME = 'inventory-service';
const PORT = envInt('INVENTORY_SERVICE_PORT', 3002);
const RESERVATION_TTL_SECONDS = envInt('RESERVATION_TTL_SECONDS', 300);
const EXPIRATION_SCAN_INTERVAL_MS = envInt('EXPIRATION_SCAN_INTERVAL_MS', 5000);
const EXPIRATION_BATCH_SIZE = envInt('EXPIRATION_BATCH_SIZE', 100);
const OUTBOX_POLL_INTERVAL_MS = envInt('OUTBOX_POLL_INTERVAL_MS', 500);
const OUTBOX_BATCH_SIZE = envInt('OUTBOX_BATCH_SIZE', 50);
const OUTBOX_MAX_RETRIES = envInt('OUTBOX_MAX_RETRIES', 5);

const logger = createLogger(SERVICE_NAME);
const metrics = createMetrics(SERVICE_NAME);
const pool = createPool();

// Domain Prometheus metrics
const reservationsTotal = new metrics.client.Counter({
  name: 'inventory_reservations_total',
  help: 'Total reservation attempts by outcome',
  labelNames: ['outcome'],
  registers: [metrics.register],
});

const reservationsExpiredTotal = new metrics.client.Counter({
  name: 'inventory_reservations_expired_total',
  help: 'Total reservations expired by TTL worker',
  registers: [metrics.register],
});

const confirmationsTotal = new metrics.client.Counter({
  name: 'inventory_confirmations_total',
  help: 'Total reservation confirmation attempts by outcome',
  labelNames: ['outcome'],
  registers: [metrics.register],
});

const releasesTotal = new metrics.client.Counter({
  name: 'inventory_releases_total',
  help: 'Total reservation release attempts by outcome',
  labelNames: ['outcome'],
  registers: [metrics.register],
});

const oversellCountGauge = new metrics.client.Gauge({
  name: 'inventory_oversell_count',
  help: 'Number of SKUs with negative or oversold stock (MUST always be 0)',
  registers: [metrics.register],
});

const outboxPendingGauge = new metrics.client.Gauge({
  name: 'inventory_outbox_pending_count',
  help: 'Number of pending events in inventory outbox',
  registers: [metrics.register],
});

const app = express();
app.use(express.json({ limit: '1mb' }));
app.use(correlationMiddleware);
app.use(metrics.middleware);
app.use(requestLoggingMiddleware(logger));

// Health & Readiness
app.get('/health', (_req, res) => {
  res.json({ status: 'ok', service: SERVICE_NAME, timestamp: new Date().toISOString() });
});

app.get('/ready', asyncHandler(async (_req, res) => {
  await checkDatabase(pool);
  res.json({ status: 'ready', service: SERVICE_NAME });
}));

app.get('/metrics', metrics.metricsHandler);

// Public-safe internal inventory endpoints
app.use('/internal', internalAuthMiddleware);

app.post('/internal/reserve', asyncHandler(async (req, res) => {
  const { store_id, product_id, qty = 1, user_id, ttl_seconds, idempotency_key } = req.body || {};
  if (!store_id || !product_id || !user_id) {
    return res.status(400).json({ error: 'store_id, product_id, and user_id are required', code: 'VALIDATION_ERROR' });
  }
  const parsedQty = Number(qty);
  if (!Number.isInteger(parsedQty) || parsedQty <= 0) {
    return res.status(400).json({ error: 'qty must be a positive integer', code: 'INVALID_QUANTITY' });
  }

  try {
    const result = await reserveStock({
      pool,
      storeId: String(store_id),
      productId: String(product_id),
      userId: String(user_id),
      qty: parsedQty,
      ttlSeconds: ttl_seconds ? Number(ttl_seconds) : RESERVATION_TTL_SECONDS,
      idempotencyKey: idempotency_key || req.headers['idempotency-key'] || null,
      correlationId: req.correlationId,
    });
    reservationsTotal.inc({ outcome: result.idempotent_replay ? 'idempotent_replay' : 'reserved' });
    return res.status(201).json({
      reservation_id: result.reservation.id,
      store_id: result.reservation.store_id,
      product_id: result.reservation.product_id,
      user_id: result.reservation.user_id,
      qty: result.reservation.qty,
      status: result.reservation.status,
      expires_at: result.reservation.expires_at,
      idempotent_replay: result.idempotent_replay,
    });
  } catch (err) {
    if (err.code === 'SOLD_OUT') {
      reservationsTotal.inc({ outcome: 'sold_out' });
    } else {
      reservationsTotal.inc({ outcome: 'error' });
    }
    throw err;
  }
}));

app.post('/internal/reservations/:id/confirm', asyncHandler(async (req, res) => {
  const { order_id } = req.body || {};
  try {
    const result = await confirmReservation({
      pool,
      reservationId: req.params.id,
      orderId: order_id || null,
      correlationId: req.correlationId,
    });
    confirmationsTotal.inc({
      outcome: result.already_confirmed
        ? 'already_confirmed'
        : result.late_capture
          ? 'confirmed_late'
          : 'confirmed',
    });
    return res.json({
      reservation_id: result.reservation.id,
      status: result.reservation.status,
      already_confirmed: result.already_confirmed,
      late_capture: result.late_capture,
    });
  } catch (err) {
    confirmationsTotal.inc({ outcome: err.code || 'error' });
    throw err;
  }
}));

app.post('/internal/reservations/:id/release', asyncHandler(async (req, res) => {
  const { reason } = req.body || {};
  const result = await releaseReservation({
    pool,
    reservationId: req.params.id,
    reason: reason || 'PAYMENT_FAILED',
    correlationId: req.correlationId,
  });
  releasesTotal.inc({ outcome: result.already_released ? 'already_released' : 'released' });
  return res.json({
    reservation_id: result.reservation.id,
    status: result.reservation.status,
    already_released: result.already_released,
  });
}));

app.get('/internal/reservations/:id', asyncHandler(async (req, res) => {
  const reservation = await getReservationById(pool, req.params.id);
  if (!reservation) {
    return res.status(404).json({ error: 'Reservation not found', code: 'RESERVATION_NOT_FOUND' });
  }
  return res.json(reservation);
}));

app.get('/internal/stock/:storeId/:productId', asyncHandler(async (req, res) => {
  const item = await getStock(pool, req.params.storeId, req.params.productId);
  if (!item) {
    return res.status(404).json({ error: 'SKU not found', code: 'SKU_NOT_FOUND' });
  }
  return res.json(item);
}));

app.get('/internal/audit/oversell', asyncHandler(async (_req, res) => {
  const audit = await getOversellAudit(pool);
  oversellCountGauge.set(audit.negative_stock_count + audit.oversold_sku_count);
  return res.json({
    ...audit,
    zero_oversell_verified: audit.negative_stock_count === 0 && audit.oversold_sku_count === 0,
    checked_at: new Date().toISOString(),
  });
}));

app.get('/internal/outbox/status', asyncHandler(async (_req, res) => {
  const { rows } = await pool.query(`
    SELECT status, COUNT(*)::int AS count
    FROM inventory.outbox_events
    GROUP BY status
  `);
  const summary = { PENDING: 0, PUBLISHED: 0, FAILED: 0 };
  for (const r of rows) summary[r.status] = r.count;
  outboxPendingGauge.set(summary.PENDING);
  return res.json({ service: SERVICE_NAME, outbox: summary });
}));

app.post('/internal/outbox/replay', asyncHandler(async (req, res) => {
  const { from_id = 0, event_type, status } = req.body || {};
  const rows = await replayOutboxEvents(pool, 'inventory.outbox_events', {
    fromId: Number(from_id) || 0,
    eventType: event_type,
    status,
  });
  return res.json({ replayed_count: rows.length, events: rows.slice(0, 50) });
}));

// Eval reset hook (strictly gated)
app.post('/internal/eval/reset', asyncHandler(async (req, res) => {
  if (!envBool('ENABLE_EVAL_ENDPOINTS', false)) {
    return res.status(404).json({ error: 'Not found' });
  }
  const { store_id, product_id, stock } = req.body || {};
  if (!store_id || !product_id || typeof stock !== 'number' || stock < 0) {
    return res.status(400).json({ error: 'store_id, product_id, and non-negative numeric stock required' });
  }
  const item = await evalResetStock({ pool, storeId: store_id, productId: product_id, stock });
  return res.json({ stock: item });
}));

app.use(createErrorHandler(logger));

// Background workers
let outboxWorker = null;
let kafkaProducer = null;
let expiryTimer = null;
let auditTimer = null;

async function startWorkers() {
  // 1. Reservation Expiration Worker
  const runExpiry = async () => {
    try {
      const expiredIds = await expireReservationsBatch({ pool, batchSize: EXPIRATION_BATCH_SIZE });
      if (expiredIds.length > 0) {
        reservationsExpiredTotal.inc(expiredIds.length);
        logger.info({ count: expiredIds.length, reservation_ids: expiredIds }, 'Expired overdue reservations');
      }
    } catch (err) {
      logger.error({ err: err.message }, 'Reservation expiration scan failed');
    }
  };
  expiryTimer = setInterval(runExpiry, EXPIRATION_SCAN_INTERVAL_MS);
  expiryTimer.unref();

  // 2. Periodic invariant & outbox gauge updater for Prometheus
  const updateGauges = async () => {
    try {
      const audit = await getOversellAudit(pool);
      oversellCountGauge.set(audit.negative_stock_count + audit.oversold_sku_count);
      const pending = await pool.query(`SELECT COUNT(*)::int AS cnt FROM inventory.outbox_events WHERE status = 'PENDING'`);
      outboxPendingGauge.set(pending.rows[0].cnt);
    } catch {
      // ignore transient DB error during gauge refresh
    }
  };
  auditTimer = setInterval(updateGauges, 10000);
  auditTimer.unref();

  // 3. Outbox Publisher to Kafka/Redpanda
  try {
    const kafka = createKafkaClient(SERVICE_NAME);
    kafkaProducer = kafka.producer({ idempotent: true });
    await kafkaProducer.connect();
    outboxWorker = startOutboxPublisher({
      pool,
      outboxTable: 'inventory.outbox_events',
      producer: kafkaProducer,
      logger,
      metrics,
      pollIntervalMs: OUTBOX_POLL_INTERVAL_MS,
      batchSize: OUTBOX_BATCH_SIZE,
      maxRetries: OUTBOX_MAX_RETRIES,
    });
    logger.info('Inventory outbox publisher started');
  } catch (err) {
    logger.error({ err: err.message }, 'Kafka producer failed to connect; will retry in background');
    setTimeout(() => {
      startOutboxOnly().catch(() => {});
    }, 5000).unref();
  }
}

async function startOutboxOnly() {
  if (outboxWorker) return;
  const kafka = createKafkaClient(SERVICE_NAME);
  kafkaProducer = kafka.producer({ idempotent: true });
  await kafkaProducer.connect();
  outboxWorker = startOutboxPublisher({
    pool,
    outboxTable: 'inventory.outbox_events',
    producer: kafkaProducer,
    logger,
    metrics,
    pollIntervalMs: OUTBOX_POLL_INTERVAL_MS,
    batchSize: OUTBOX_BATCH_SIZE,
    maxRetries: OUTBOX_MAX_RETRIES,
  });
  logger.info('Inventory outbox publisher started on retry');
}

const server = app.listen(PORT, () => {
  logger.info({ port: PORT }, `${SERVICE_NAME} listening`);
  startWorkers();
});

async function shutdown() {
  logger.info('Shutting down inventory-service');
  if (expiryTimer) clearInterval(expiryTimer);
  if (auditTimer) clearInterval(auditTimer);
  if (outboxWorker) outboxWorker.stop();
  server.close();
  if (kafkaProducer) await kafkaProducer.disconnect().catch(() => {});
  await pool.end().catch(() => {});
  process.exit(0);
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
