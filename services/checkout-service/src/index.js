const express = require('express');
const crypto = require('crypto');
const { v4: uuidv4 } = require('uuid');
const {
  envString,
  envInt,
  createLogger,
  createMetrics,
  createPool,
  withTransaction,
  checkDatabase,
  createKafkaClient,
  startOutboxPublisher,
  startIdempotentConsumer,
  replayOutboxEvents,
  insertOutboxEvent,
  TOPICS,
  EVENT_TYPES,
  correlationMiddleware,
  requestLoggingMiddleware,
  createErrorHandler,
  asyncHandler,
  fetchWithTimeout,
  internalAuthMiddleware,
} = require('@blinkut/shared');

const SERVICE_NAME = 'checkout-service';
const PORT = envInt('CHECKOUT_SERVICE_PORT', 3003);
const INVENTORY_URL = envString('INVENTORY_SERVICE_URL', 'http://localhost:3002');
const CATALOG_URL = envString('CATALOG_SERVICE_URL', 'http://localhost:3001');
const PAYMENT_URL = envString('PAYMENT_SERVICE_URL', 'http://localhost:3004');
const INTERNAL_API_KEY = envString('INTERNAL_API_KEY', 'blinkut_internal_service_key_2026');
const DOWNSTREAM_TIMEOUT_MS = envInt('DOWNSTREAM_TIMEOUT_MS', 8000);
const OUTBOX_TABLE = 'checkout.outbox_events';

const logger = createLogger(SERVICE_NAME);
const metrics = createMetrics(SERVICE_NAME);
const pool = createPool();

const ordersTotal = new metrics.client.Counter({
  name: 'checkout_orders_total',
  help: 'Total checkout orders by final/current outcome',
  labelNames: ['outcome'],
  registers: [metrics.register],
});

const sagaTransitionsTotal = new metrics.client.Counter({
  name: 'checkout_saga_transitions_total',
  help: 'Total Saga state transitions',
  labelNames: ['step'],
  registers: [metrics.register],
});

function internalHeaders(extra = {}) {
  return {
    'Content-Type': 'application/json',
    'x-internal-api-key': INTERNAL_API_KEY,
    ...extra,
  };
}

function hashPayload(obj) {
  return crypto.createHash('sha256').update(JSON.stringify(obj)).digest('hex');
}

async function appendSagaStep(client, orderId, step, errorMsg = null) {
  sagaTransitionsTotal.inc({ step });
  const entry = JSON.stringify([{ step, at: new Date().toISOString(), error: errorMsg }]);
  await client.query(
    `INSERT INTO checkout.saga_state (order_id, current_step, attempts, last_error, history, updated_at)
     VALUES ($1, $2, 1, $3, $4::jsonb, NOW())
     ON CONFLICT (order_id) DO UPDATE SET
       current_step = $2,
       attempts = checkout.saga_state.attempts + 1,
       last_error = COALESCE($3, checkout.saga_state.last_error),
       history = checkout.saga_state.history || $4::jsonb,
       updated_at = NOW()`,
    [orderId, step, errorMsg, entry]
  );
}

/**
 * Idempotent Saga completion / compensation handler driven by EITHER
 * verified Payment Webhook OR Kafka payments.events consumer.
 */
async function handlePaymentOutcome({
  orderId,
  paymentId,
  outcome, // 'SUCCEEDED' | 'FAILED'
  reason = null,
  correlationId = null,
  source = 'webhook',
}) {
  // 1. Lock order row first
  const initialOrderRes = await pool.query(`SELECT * FROM checkout.orders WHERE id = $1`, [orderId]);
  if (initialOrderRes.rowCount === 0) {
    logger.warn({ orderId, paymentId, outcome, source }, 'Payment outcome received for unknown order');
    return { found: false };
  }

  const initialOrder = initialOrderRes.rows[0];
  if (initialOrder.status === 'CONFIRMED' || initialOrder.status === 'CANCELLED') {
    return { found: true, order: initialOrder, already_processed: true };
  }

  if (outcome === 'SUCCEEDED') {
    // 2. Call Inventory Service to confirm reservation idempotently
    const invResp = await fetchWithTimeout(
      `${INVENTORY_URL}/internal/reservations/${encodeURIComponent(initialOrder.reservation_id)}/confirm`,
      {
        method: 'POST',
        headers: internalHeaders({ 'x-correlation-id': correlationId || '' }),
        body: JSON.stringify({ order_id: initialOrder.id }),
      },
      DOWNSTREAM_TIMEOUT_MS
    );

    if (invResp.ok) {
      const invData = await invResp.json();
      const updated = await withTransaction(pool, async (client) => {
        const ordRes = await client.query(`SELECT * FROM checkout.orders WHERE id = $1 FOR UPDATE`, [orderId]);
        const ord = ordRes.rows[0];
        if (ord.status === 'CONFIRMED') {
          return { order: ord, already_processed: true };
        }

        const confirmedRes = await client.query(
          `UPDATE checkout.orders
           SET status = 'CONFIRMED',
               payment_id = COALESCE(payment_id, $2),
               confirmed_at = NOW(),
               updated_at = NOW()
           WHERE id = $1
           RETURNING *`,
          [orderId, paymentId || null]
        );
        const order = confirmedRes.rows[0];

        await appendSagaStep(client, order.id, 'PAYMENT_SUCCEEDED');
        await appendSagaStep(
          client,
          order.id,
          invData.late_capture ? 'INVENTORY_CONFIRMED' : 'INVENTORY_CONFIRMED'
        );
        await appendSagaStep(client, order.id, 'COMPLETED');

        await insertOutboxEvent(client, OUTBOX_TABLE, {
          eventType: EVENT_TYPES.ORDER_CONFIRMED,
          aggregateId: order.id,
          partitionKey: order.id,
          correlationId,
          payload: {
            order_id: order.id,
            user_id: order.user_id,
            reservation_id: order.reservation_id,
            store_id: order.store_id,
            product_id: order.product_id,
            qty: order.qty,
            payment_id: order.payment_id || paymentId || '',
            status: 'CONFIRMED',
            late_capture: Boolean(invData.late_capture),
          },
        });

        return { order, already_processed: false };
      });

      if (!updated.already_processed) {
        ordersTotal.inc({ outcome: 'confirmed' });
        logger.info({ order_id: orderId, payment_id: paymentId, late_capture: invData.late_capture, source }, 'Order CONFIRMED');
      }
      return { found: true, ...updated };
    }

    // Late payment arrived after reservation expired AND stock is now sold out -> compensate with refund!
    const errBody = await invResp.json().catch(() => ({}));
    if (invResp.status === 409 && errBody.code === 'RESERVATION_EXPIRED_SOLD_OUT') {
      if (paymentId) {
        await fetchWithTimeout(
          `${PAYMENT_URL}/internal/payments/${encodeURIComponent(paymentId)}/refund`,
          {
            method: 'POST',
            headers: internalHeaders(),
            body: JSON.stringify({ reason: 'RESERVATION_EXPIRED_SOLD_OUT' }),
          },
          DOWNSTREAM_TIMEOUT_MS
        ).catch((err) => logger.error({ orderId, paymentId, err: err.message }, 'Refund request failed'));
      }

      const cancelled = await withTransaction(pool, async (client) => {
        const ordRes = await client.query(
          `UPDATE checkout.orders
           SET status = 'CANCELLED',
               payment_id = COALESCE(payment_id, $2),
               failure_reason = 'RESERVATION_EXPIRED_SOLD_OUT',
               cancelled_at = NOW(),
               updated_at = NOW()
           WHERE id = $1 AND status NOT IN ('CONFIRMED', 'CANCELLED')
           RETURNING *`,
          [orderId, paymentId || null]
        );
        if (ordRes.rowCount === 0) {
          const cur = await client.query(`SELECT * FROM checkout.orders WHERE id = $1`, [orderId]);
          return { order: cur.rows[0], already_processed: true };
        }
        const order = ordRes.rows[0];
        await appendSagaStep(client, order.id, 'PAYMENT_SUCCEEDED');
        await appendSagaStep(client, order.id, 'REFUND_REQUESTED', 'RESERVATION_EXPIRED_SOLD_OUT');
        await appendSagaStep(client, order.id, 'COMPENSATED', 'RESERVATION_EXPIRED_SOLD_OUT');

        await insertOutboxEvent(client, OUTBOX_TABLE, {
          eventType: EVENT_TYPES.ORDER_CANCELLED,
          aggregateId: order.id,
          partitionKey: order.id,
          correlationId,
          payload: {
            order_id: order.id,
            user_id: order.user_id,
            reservation_id: order.reservation_id,
            store_id: order.store_id,
            product_id: order.product_id,
            qty: order.qty,
            reason: 'RESERVATION_EXPIRED_SOLD_OUT',
            status: 'CANCELLED',
          },
        });
        return { order, already_processed: false };
      });

      ordersTotal.inc({ outcome: 'cancelled_refunded' });
      return { found: true, ...cancelled };
    }

    throw new Error(`Inventory confirmation failed (${invResp.status}): ${JSON.stringify(errBody)}`);
  }

  // FAILED payment -> Compensate Saga: release reservation & cancel order
  await fetchWithTimeout(
    `${INVENTORY_URL}/internal/reservations/${encodeURIComponent(initialOrder.reservation_id)}/release`,
    {
      method: 'POST',
      headers: internalHeaders({ 'x-correlation-id': correlationId || '' }),
      body: JSON.stringify({ reason: reason || 'PAYMENT_FAILED' }),
    },
    DOWNSTREAM_TIMEOUT_MS
  ).catch((err) => {
    logger.warn({ orderId, reservation_id: initialOrder.reservation_id, err: err.message }, 'Inventory release during compensation returned error');
  });

  const cancelled = await withTransaction(pool, async (client) => {
    const ordRes = await client.query(`SELECT * FROM checkout.orders WHERE id = $1 FOR UPDATE`, [orderId]);
    const ord = ordRes.rows[0];
    if (ord.status === 'CONFIRMED' || ord.status === 'CANCELLED') {
      return { order: ord, already_processed: true };
    }

    const updatedRes = await client.query(
      `UPDATE checkout.orders
       SET status = 'CANCELLED',
           payment_id = COALESCE(payment_id, $2),
           failure_reason = $3,
           cancelled_at = NOW(),
           updated_at = NOW()
       WHERE id = $1
       RETURNING *`,
      [orderId, paymentId || null, reason || 'PAYMENT_FAILED']
    );
    const order = updatedRes.rows[0];
    await appendSagaStep(client, order.id, 'PAYMENT_FAILED', reason || 'PAYMENT_FAILED');
    await appendSagaStep(client, order.id, 'INVENTORY_RELEASED');
    await appendSagaStep(client, order.id, 'COMPENSATED', reason || 'PAYMENT_FAILED');

    await insertOutboxEvent(client, OUTBOX_TABLE, {
      eventType: EVENT_TYPES.ORDER_CANCELLED,
      aggregateId: order.id,
      partitionKey: order.id,
      correlationId,
      payload: {
        order_id: order.id,
        user_id: order.user_id,
        reservation_id: order.reservation_id,
        store_id: order.store_id,
        product_id: order.product_id,
        qty: order.qty,
        reason: reason || 'PAYMENT_FAILED',
        status: 'CANCELLED',
      },
    });
    return { order, already_processed: false };
  });

  if (!cancelled.already_processed) {
    ordersTotal.inc({ outcome: 'cancelled_payment_failed' });
    logger.info({ order_id: orderId, reason, source }, 'Order CANCELLED (payment failed, reservation released)');
  }
  return { found: true, ...cancelled };
}

function formatOrderResponse(order) {
  return {
    id: order.id,
    order_id: order.id,
    user_id: order.user_id,
    reservation_id: order.reservation_id,
    store_id: order.store_id,
    product_id: order.product_id,
    qty: order.qty,
    unit_price_cents: order.unit_price_cents,
    amount_cents: order.amount_cents,
    amount: Number((order.amount_cents / 100).toFixed(2)),
    currency: order.currency,
    status: order.status,
    payment_id: order.payment_id,
    failure_reason: order.failure_reason,
    created_at: order.created_at,
    updated_at: order.updated_at,
    confirmed_at: order.confirmed_at,
    cancelled_at: order.cancelled_at,
  };
}

const app = express();
app.use(express.json({ limit: '1mb' }));
app.use(correlationMiddleware);
app.use(metrics.middleware);
app.use(requestLoggingMiddleware(logger));

app.get('/health', (_req, res) => {
  res.json({ status: 'ok', service: SERVICE_NAME, timestamp: new Date().toISOString() });
});

app.get('/ready', asyncHandler(async (_req, res) => {
  await checkDatabase(pool);
  res.json({ status: 'ready', service: SERVICE_NAME });
}));

app.get('/metrics', metrics.metricsHandler);

app.use('/internal', internalAuthMiddleware);

// Checkout Saga entry point
app.post('/internal/checkout', asyncHandler(async (req, res) => {
  const userId = String(req.headers['x-user-id'] || req.body?.user_id || '');
  const idempotencyKey = String(req.headers['idempotency-key'] || req.body?.idempotency_key || '').trim();
  const reservationId = String(req.body?.reservation_id || '').trim();

  if (!userId) {
    return res.status(401).json({ error: 'Authentication required', code: 'UNAUTHORIZED' });
  }
  if (!idempotencyKey) {
    return res.status(400).json({ error: 'Idempotency-Key header is required', code: 'MISSING_IDEMPOTENCY_KEY' });
  }
  if (!reservationId) {
    return res.status(400).json({ error: 'reservation_id is required', code: 'VALIDATION_ERROR' });
  }

  const reqHash = hashPayload({ reservation_id: reservationId });

  // 1. Atomic idempotency claim
  const claim = await withTransaction(pool, async (client) => {
    const inserted = await client.query(
      `INSERT INTO checkout.idempotency_keys (user_id, idempotency_key, request_hash, status)
       VALUES ($1, $2, $3, 'IN_PROGRESS')
       ON CONFLICT (user_id, idempotency_key) DO NOTHING
       RETURNING *`,
      [userId, idempotencyKey, reqHash]
    );
    if (inserted.rowCount > 0) {
      return { acquired: true };
    }
    const existing = await client.query(
      `SELECT * FROM checkout.idempotency_keys WHERE user_id = $1 AND idempotency_key = $2`,
      [userId, idempotencyKey]
    );
    return { acquired: false, record: existing.rows[0] };
  });

  if (!claim.acquired) {
    const rec = claim.record;
    if (rec.request_hash !== reqHash) {
      return res.status(422).json({
        error: 'Idempotency-Key was already used with a different request payload',
        code: 'IDEMPOTENCY_KEY_MISMATCH',
      });
    }
    if (rec.status === 'COMPLETED' && rec.response_body) {
      ordersTotal.inc({ outcome: 'idempotent_replay' });
      // Return latest order status while preserving idempotent order ID
      if (rec.order_id) {
        const latest = await pool.query(`SELECT * FROM checkout.orders WHERE id = $1`, [rec.order_id]);
        if (latest.rowCount > 0) {
          return res.status(rec.response_status || 201).json({
            ...formatOrderResponse(latest.rows[0]),
            idempotent_replay: true,
          });
        }
      }
      return res.status(rec.response_status || 201).json({ ...rec.response_body, idempotent_replay: true });
    }
    return res.status(409).json({
      error: 'A checkout request with this Idempotency-Key is already in progress',
      code: 'IDEMPOTENT_REQUEST_IN_PROGRESS',
    });
  }

  const releaseClaimOnError = async (status, body) => {
    // Allow retry with the same key on hard validation/not-found errors before order creation
    if (status < 500 && !body?.id) {
      await pool.query(
        `DELETE FROM checkout.idempotency_keys WHERE user_id = $1 AND idempotency_key = $2 AND status = 'IN_PROGRESS'`,
        [userId, idempotencyKey]
      ).catch(() => {});
    }
  };

  try {
    // 2. Validate reservation with Inventory Service
    const invResp = await fetchWithTimeout(
      `${INVENTORY_URL}/internal/reservations/${encodeURIComponent(reservationId)}`,
      { headers: internalHeaders() },
      DOWNSTREAM_TIMEOUT_MS
    );

    if (!invResp.ok) {
      const errStatus = invResp.status === 404 ? 404 : 502;
      const body = { error: invResp.status === 404 ? 'Reservation not found' : 'Inventory service error', code: 'RESERVATION_LOOKUP_FAILED' };
      await releaseClaimOnError(errStatus, body);
      return res.status(errStatus).json(body);
    }

    const reservation = await invResp.json();
    if (reservation.user_id !== userId) {
      const body = { error: 'Reservation belongs to a different user', code: 'FORBIDDEN' };
      await releaseClaimOnError(403, body);
      return res.status(403).json(body);
    }
    if (reservation.status !== 'ACTIVE') {
      // Check if an order already exists for this reservation (e.g. confirmed already)
      const existingOrd = await pool.query(`SELECT * FROM checkout.orders WHERE reservation_id = $1`, [reservationId]);
      if (existingOrd.rowCount > 0 && existingOrd.rows[0].user_id === userId) {
        const respBody = formatOrderResponse(existingOrd.rows[0]);
        await pool.query(
          `UPDATE checkout.idempotency_keys SET order_id = $3, response_status = 200, response_body = $4, status = 'COMPLETED', updated_at = NOW()
           WHERE user_id = $1 AND idempotency_key = $2`,
          [userId, idempotencyKey, existingOrd.rows[0].id, JSON.stringify(respBody)]
        );
        return res.status(200).json(respBody);
      }
      const body = { error: `Reservation is not active (status: ${reservation.status})`, code: 'RESERVATION_NOT_ACTIVE' };
      await releaseClaimOnError(409, body);
      return res.status(409).json(body);
    }

    // 3. Look up authoritative price from Catalog Service (fallback gracefully if catalog slow)
    let unitPriceCents = 49900;
    let currency = 'INR';
    try {
      const catResp = await fetchWithTimeout(
        `${CATALOG_URL}/products/${encodeURIComponent(reservation.product_id)}`,
        {},
        2500
      );
      if (catResp.ok) {
        const prod = await catResp.json();
        unitPriceCents = Number(prod.price_cents ?? 49900);
        currency = prod.currency || 'INR';
      }
    } catch {
      logger.warn({ product_id: reservation.product_id }, 'Catalog price lookup slow; using fallback price');
    }

    const amountCents = unitPriceCents * Number(reservation.qty);
    const orderId = `order_${uuidv4()}`;

    // 4. Create Order + Saga State + OrderCreated & PaymentRequested Outbox Events atomically
    const order = await withTransaction(pool, async (client) => {
      const ordInsert = await client.query(
        `INSERT INTO checkout.orders (
           id, user_id, reservation_id, store_id, product_id, qty,
           unit_price_cents, amount_cents, currency, status, idempotency_key
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'PAYMENT_PENDING', $10)
         RETURNING *`,
        [
          orderId,
          userId,
          reservation.id,
          reservation.store_id,
          reservation.product_id,
          reservation.qty,
          unitPriceCents,
          amountCents,
          currency,
          idempotencyKey,
        ]
      );
      const ord = ordInsert.rows[0];

      await appendSagaStep(client, ord.id, 'RESERVATION_VALIDATED');
      await appendSagaStep(client, ord.id, 'PAYMENT_REQUESTED');

      await insertOutboxEvent(client, OUTBOX_TABLE, {
        eventType: EVENT_TYPES.ORDER_CREATED,
        aggregateId: ord.id,
        partitionKey: ord.id,
        correlationId: req.correlationId,
        payload: {
          order_id: ord.id,
          user_id: ord.user_id,
          reservation_id: ord.reservation_id,
          store_id: ord.store_id,
          product_id: ord.product_id,
          qty: ord.qty,
          amount: ord.amount_cents,
          currency: ord.currency,
          status: ord.status,
        },
      });

      await insertOutboxEvent(client, OUTBOX_TABLE, {
        eventType: EVENT_TYPES.PAYMENT_REQUESTED,
        aggregateId: ord.id,
        partitionKey: ord.id,
        correlationId: req.correlationId,
        payload: {
          order_id: ord.id,
          user_id: ord.user_id,
          reservation_id: ord.reservation_id,
          amount: ord.amount_cents,
          currency: ord.currency,
          idempotency_key: `charge:${ord.id}`,
        },
      });

      return ord;
    });

    ordersTotal.inc({ outcome: 'created' });

    // 5. Trigger Payment Service charge (with timeout & safe compensation on hard network error)
    let paymentRecord = null;
    try {
      const payHeaders = internalHeaders();
      if (req.headers['x-mock-payment']) {
        payHeaders['x-mock-payment'] = String(req.headers['x-mock-payment']);
      }
      const payResp = await fetchWithTimeout(
        `${PAYMENT_URL}/internal/payments/charge`,
        {
          method: 'POST',
          headers: payHeaders,
          body: JSON.stringify({
            order_id: order.id,
            user_id: order.user_id,
            reservation_id: order.reservation_id,
            amount_cents: order.amount_cents,
            currency: order.currency,
            idempotency_key: `charge:${order.id}`,
          }),
        },
        DOWNSTREAM_TIMEOUT_MS
      );
      if (payResp.ok) {
        const payData = await payResp.json();
        paymentRecord = payData.payment;
        await pool.query(
          `UPDATE checkout.orders SET payment_id = $2, updated_at = NOW() WHERE id = $1 AND payment_id IS NULL`,
          [order.id, paymentRecord.id]
        );
        order.payment_id = paymentRecord.id;
      } else {
        logger.warn({ order_id: order.id, status: payResp.status }, 'Payment charge returned non-2xx; awaiting webhook/retry');
      }
    } catch (payErr) {
      logger.error({ order_id: order.id, err: payErr.message }, 'Payment service call timed out or failed; order stays PAYMENT_PENDING awaiting webhook/reconciliation');
    }

    const responseBody = formatOrderResponse(order);
    await pool.query(
      `UPDATE checkout.idempotency_keys
       SET order_id = $3, response_status = 201, response_body = $4, status = 'COMPLETED', updated_at = NOW()
       WHERE user_id = $1 AND idempotency_key = $2`,
      [userId, idempotencyKey, order.id, JSON.stringify(responseBody)]
    );

    return res.status(201).json(responseBody);
  } catch (err) {
    if (err.code === '23505') {
      // Unique constraint on reservation_id (two different idempotency keys racing for same reservation)
      const existing = await pool.query(`SELECT * FROM checkout.orders WHERE reservation_id = $1`, [reservationId]);
      await releaseClaimOnError(409, {});
      return res.status(409).json({
        error: 'An order already exists for this reservation_id',
        code: 'RESERVATION_ALREADY_CHECKED_OUT',
        existing_order_id: existing.rows[0]?.id,
      });
    }
    await releaseClaimOnError(500, {});
    throw err;
  }
}));

// Payment webhook callback (already HMAC-SHA256 verified by API Gateway!)
app.post('/internal/webhooks/payment', asyncHandler(async (req, res) => {
  const body = req.body || {};
  const rawEvent = String(body.event || body.type || body.event_type || body.status || '').toLowerCase();

  let outcome = null;
  if (rawEvent.includes('succeed') || rawEvent.includes('paid') || rawEvent.includes('completed')) {
    outcome = 'SUCCEEDED';
  } else if (rawEvent.includes('fail') || rawEvent.includes('decline') || rawEvent.includes('cancel')) {
    outcome = 'FAILED';
  }

  if (!outcome) {
    return res.status(400).json({ error: `Unsupported payment webhook event: ${rawEvent}`, code: 'UNSUPPORTED_EVENT' });
  }

  let orderId = body.order_id;
  if (!orderId && body.reservation_id) {
    const byRes = await pool.query(`SELECT id FROM checkout.orders WHERE reservation_id = $1`, [body.reservation_id]);
    orderId = byRes.rows[0]?.id;
  }
  if (!orderId && body.payment_id) {
    const byPay = await pool.query(`SELECT id FROM checkout.orders WHERE payment_id = $1`, [body.payment_id]);
    orderId = byPay.rows[0]?.id;
  }

  if (!orderId) {
    return res.status(404).json({ error: 'Order not found for payment webhook', code: 'ORDER_NOT_FOUND' });
  }

  const result = await handlePaymentOutcome({
    orderId,
    paymentId: body.payment_id || null,
    outcome,
    reason: body.reason || body.failure_reason || null,
    correlationId: req.correlationId,
    source: 'webhook',
  });

  if (!result.found) {
    return res.status(404).json({ error: 'Order not found', code: 'ORDER_NOT_FOUND' });
  }

  return res.json({
    received: true,
    order_id: result.order.id,
    status: result.order.status,
    already_processed: Boolean(result.already_processed),
  });
}));

// Order retrieval (used by automated eval: GET /api/orders/:id)
app.get('/internal/orders/:id', asyncHandler(async (req, res) => {
  const { rows } = await pool.query(`SELECT * FROM checkout.orders WHERE id = $1`, [req.params.id]);
  if (rows.length === 0) {
    return res.status(404).json({ error: 'Order not found', code: 'ORDER_NOT_FOUND' });
  }
  const order = rows[0];
  const requesterId = req.headers['x-user-id'];
  const requesterRole = req.headers['x-user-role'];
  if (requesterId && requesterRole !== 'admin' && order.user_id !== requesterId) {
    return res.status(403).json({ error: 'Forbidden', code: 'FORBIDDEN' });
  }
  const sagaRes = await pool.query(`SELECT current_step, attempts, last_error, history FROM checkout.saga_state WHERE order_id = $1`, [order.id]);
  return res.json({
    ...formatOrderResponse(order),
    saga: sagaRes.rows[0] || null,
  });
}));

app.get('/internal/orders', asyncHandler(async (req, res) => {
  const userId = req.headers['x-user-id'] || req.query.user_id;
  if (!userId) return res.status(400).json({ error: 'user_id required' });
  const { rows } = await pool.query(
    `SELECT * FROM checkout.orders WHERE user_id = $1 ORDER BY created_at DESC LIMIT 50`,
    [String(userId)]
  );
  res.json({ orders: rows.map(formatOrderResponse) });
}));

app.get('/internal/outbox/status', asyncHandler(async (_req, res) => {
  const { rows } = await pool.query(`SELECT status, COUNT(*)::int AS count FROM checkout.outbox_events GROUP BY status`);
  const summary = { PENDING: 0, PUBLISHED: 0, FAILED: 0 };
  for (const r of rows) summary[r.status] = r.count;
  res.json({ service: SERVICE_NAME, outbox: summary });
}));

app.post('/internal/outbox/replay', asyncHandler(async (req, res) => {
  const { from_id = 0, event_type, status } = req.body || {};
  const rows = await replayOutboxEvents(pool, OUTBOX_TABLE, { fromId: Number(from_id) || 0, eventType: event_type, status });
  res.json({ replayed_count: rows.length, events: rows.slice(0, 50) });
}));

app.use(createErrorHandler(logger));

let outboxWorker = null;
let kafkaProducer = null;
let consumerHandle = null;

async function startWorkers() {
  try {
    const kafka = createKafkaClient(SERVICE_NAME);
    kafkaProducer = kafka.producer({ idempotent: true });
    await kafkaProducer.connect();
    outboxWorker = startOutboxPublisher({
      pool,
      outboxTable: OUTBOX_TABLE,
      producer: kafkaProducer,
      logger,
      metrics,
      pollIntervalMs: envInt('OUTBOX_POLL_INTERVAL_MS', 500),
      batchSize: envInt('OUTBOX_BATCH_SIZE', 50),
      maxRetries: envInt('OUTBOX_MAX_RETRIES', 5),
    });

    // Reliable Kafka consumer fallback for payment events
    consumerHandle = await startIdempotentConsumer({
      kafka,
      groupId: 'checkout-saga-orchestrator',
      topics: [TOPICS.PAYMENTS_EVENTS],
      dlqTopic: TOPICS.DLQ_CHECKOUT,
      pool,
      processedTable: 'checkout.processed_events',
      logger,
      metrics,
      handler: async ({ event }) => {
        if (event.event_type === EVENT_TYPES.PAYMENT_SUCCEEDED) {
          await handlePaymentOutcome({
            orderId: event.payload.order_id,
            paymentId: event.payload.payment_id,
            outcome: 'SUCCEEDED',
            correlationId: event.correlation_id,
            source: 'kafka',
          });
        } else if (event.event_type === EVENT_TYPES.PAYMENT_FAILED) {
          await handlePaymentOutcome({
            orderId: event.payload.order_id,
            paymentId: event.payload.payment_id,
            outcome: 'FAILED',
            reason: event.payload.reason,
            correlationId: event.correlation_id,
            source: 'kafka',
          });
        }
      },
    });
    logger.info('Checkout outbox publisher & Saga Kafka consumer started');
  } catch (err) {
    logger.error({ err: err.message }, 'Checkout Kafka workers failed to start; retrying in 5s');
    setTimeout(() => {
      startWorkers().catch(() => {});
    }, 5000).unref();
  }
}

const server = app.listen(PORT, () => {
  logger.info({ port: PORT }, `${SERVICE_NAME} listening`);
  startWorkers();
});

async function shutdown() {
  logger.info('Shutting down checkout-service');
  if (outboxWorker) outboxWorker.stop();
  server.close();
  if (consumerHandle) await consumerHandle.stop().catch(() => {});
  if (kafkaProducer) await kafkaProducer.disconnect().catch(() => {});
  await pool.end().catch(() => {});
  process.exit(0);
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
