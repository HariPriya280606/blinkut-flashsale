const express = require('express');
const {
  envInt,
  createLogger,
  createMetrics,
  createPool,
  checkDatabase,
  createKafkaClient,
  startIdempotentConsumer,
  TOPICS,
  EVENT_TYPES,
  correlationMiddleware,
  requestLoggingMiddleware,
  createErrorHandler,
  asyncHandler,
  internalAuthMiddleware,
} = require('@blinkut/shared');

const SERVICE_NAME = 'notification-worker';
const PORT = envInt('NOTIFICATION_WORKER_PORT', 3005);

const logger = createLogger(SERVICE_NAME);
const metrics = createMetrics(SERVICE_NAME);
const pool = createPool();

const notificationsSentTotal = new metrics.client.Counter({
  name: 'notifications_sent_total',
  help: 'Total user notifications persisted/sent',
  labelNames: ['event_type'],
  registers: [metrics.register],
});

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

app.get('/internal/notifications', internalAuthMiddleware, asyncHandler(async (req, res) => {
  const userId = req.headers['x-user-id'] || req.query.user_id;
  if (!userId) {
    const { rows } = await pool.query(
      `SELECT * FROM notifications.notifications ORDER BY created_at DESC LIMIT 50`
    );
    return res.json({ notifications: rows });
  }
  const { rows } = await pool.query(
    `SELECT * FROM notifications.notifications WHERE user_id = $1 ORDER BY created_at DESC LIMIT 50`,
    [String(userId)]
  );
  return res.json({ notifications: rows });
}));

app.use(createErrorHandler(logger));

let consumerHandle = null;

function buildNotification(event) {
  const p = event.payload;
  switch (event.event_type) {
    case EVENT_TYPES.ORDER_CONFIRMED:
      return {
        user_id: p.user_id,
        order_id: p.order_id,
        title: 'Order Confirmed!',
        message: `Your flash sale order ${p.order_id} for ${p.qty}x ${p.product_id} at ${p.store_id} is CONFIRMED.`,
      };
    case EVENT_TYPES.ORDER_CANCELLED:
      return {
        user_id: p.user_id,
        order_id: p.order_id,
        title: 'Order Cancelled',
        message: `Your order ${p.order_id} was cancelled (${p.reason || 'payment failed'}). Any held stock has been released.`,
      };
    case EVENT_TYPES.ORDER_CREATED:
      return {
        user_id: p.user_id,
        order_id: p.order_id,
        title: 'Order Placed — Processing Payment',
        message: `We created order ${p.order_id} and are awaiting payment confirmation.`,
      };
    default:
      return null;
  }
}

async function startConsumer() {
  const kafka = createKafkaClient(SERVICE_NAME);
  try {
    consumerHandle = await startIdempotentConsumer({
      kafka,
      groupId: 'notification-worker-group',
      topics: [TOPICS.ORDERS_EVENTS],
      dlqTopic: TOPICS.DLQ_NOTIFICATIONS,
      pool,
      processedTable: 'notifications.processed_events',
      logger,
      metrics,
      handler: async ({ event, client }) => {
        const notif = buildNotification(event);
        if (!notif) return;

        await client.query(
          `INSERT INTO notifications.notifications (
             event_id, user_id, order_id, event_type, channel, title, message, metadata, status
           ) VALUES ($1, $2, $3, $4, 'IN_APP', $5, $6, $7, 'SENT')
           ON CONFLICT (event_id) DO NOTHING`,
          [
            event.event_id,
            notif.user_id,
            notif.order_id,
            event.event_type,
            notif.title,
            notif.message,
            JSON.stringify(event.payload),
          ]
        );
        notificationsSentTotal.inc({ event_type: event.event_type });
        logger.info({ user_id: notif.user_id, order_id: notif.order_id, event_type: event.event_type }, 'Notification sent');
      },
    });
    logger.info('Notification worker Kafka consumer started');
  } catch (err) {
    logger.error({ err: err.message }, 'Notification Kafka consumer failed; retrying in 5s');
    setTimeout(() => {
      startConsumer().catch(() => {});
    }, 5000).unref();
  }
}

const server = app.listen(PORT, () => {
  logger.info({ port: PORT }, `${SERVICE_NAME} listening`);
  startConsumer();
});

async function shutdown() {
  logger.info('Shutting down notification-worker');
  server.close();
  if (consumerHandle) await consumerHandle.stop().catch(() => {});
  await pool.end().catch(() => {});
  process.exit(0);
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
