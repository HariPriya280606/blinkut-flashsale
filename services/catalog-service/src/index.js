const express = require('express');
const {
  envInt,
  createLogger,
  createMetrics,
  createPool,
  checkDatabase,
  createRedisClient,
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

const SERVICE_NAME = 'catalog-service';
const PORT = envInt('CATALOG_SERVICE_PORT', 3001);
const CACHE_TTL_SECONDS = envInt('CATALOG_CACHE_TTL_SECONDS', 30);
const STALE_TTL_SECONDS = envInt('CATALOG_STALE_TTL_SECONDS', 300);

const logger = createLogger(SERVICE_NAME);
const metrics = createMetrics(SERVICE_NAME);
const pool = createPool();
const redis = createRedisClient(logger);

const cacheHitsTotal = new metrics.client.Counter({
  name: 'catalog_cache_hits_total',
  help: 'Catalog Redis cache hits',
  labelNames: ['type'], // fresh | stale | miss
  registers: [metrics.register],
});

const app = express();
app.use(express.json({ limit: '1mb' }));
app.use(correlationMiddleware);
app.use(metrics.middleware);
app.use(requestLoggingMiddleware(logger));

function storeCacheKey(storeId) {
  return `catalog:store:${storeId}:products`;
}
function storeStaleKey(storeId) {
  return `catalog:store:${storeId}:products:stale`;
}

async function fetchStoreProductsFromReadModel(storeId) {
  const storeRes = await pool.query(
    `SELECT id, name, city, zone, is_active FROM catalog.stores WHERE id = $1`,
    [storeId]
  );
  if (storeRes.rowCount === 0) {
    return null;
  }

  const { rows } = await pool.query(
    `SELECT
       p.id,
       p.sku,
       p.name,
       p.description,
       p.category,
       p.price_cents,
       p.currency,
       p.image_url,
       p.is_flash_sale,
       p.flash_sale_at,
       COALESCE(rm.available_stock, 0) AS available_stock,
       COALESCE(rm.reserved_stock, 0) AS reserved_stock,
       COALESCE(rm.sold_stock, 0) AS sold_stock,
       COALESCE(rm.stock_version, 0) AS stock_version,
       rm.stock_as_of
     FROM catalog.products p
     LEFT JOIN catalog.store_product_read_model rm
       ON rm.product_id = p.id AND rm.store_id = $1
     ORDER BY p.id ASC`,
    [storeId]
  );

  return {
    store: storeRes.rows[0],
    products: rows.map((r) => ({
      id: r.id,
      product_id: r.id,
      sku: r.sku,
      name: r.name,
      description: r.description,
      category: r.category,
      price_cents: r.price_cents,
      price: Number((r.price_cents / 100).toFixed(2)),
      currency: r.currency,
      image_url: r.image_url,
      is_flash_sale: r.is_flash_sale,
      flash_sale_at: r.flash_sale_at,
      available_stock: r.available_stock,
      reserved_stock: r.reserved_stock,
      sold_stock: r.sold_stock,
      in_stock: r.available_stock > 0,
      stock_version: Number(r.stock_version),
      stock_as_of: r.stock_as_of || new Date().toISOString(),
    })),
    served_from: 'read_model',
    degraded: false,
    fetched_at: new Date().toISOString(),
  };
}

async function setCache(storeId, data) {
  const serialized = JSON.stringify(data);
  try {
    await redis
      .multi()
      .set(storeCacheKey(storeId), serialized, 'EX', CACHE_TTL_SECONDS)
      .set(storeStaleKey(storeId), serialized, 'EX', STALE_TTL_SECONDS)
      .exec();
  } catch (err) {
    logger.warn({ storeId, err: err.message }, 'Failed to populate catalog cache');
  }
}

async function invalidateStoreCache(storeId) {
  try {
    await redis.del(storeCacheKey(storeId));
  } catch (err) {
    logger.warn({ storeId, err: err.message }, 'Failed to invalidate catalog cache');
  }
}

app.get('/health', (_req, res) => {
  res.json({ status: 'ok', service: SERVICE_NAME, timestamp: new Date().toISOString() });
});

app.get('/ready', asyncHandler(async (_req, res) => {
  await checkDatabase(pool);
  res.json({ status: 'ready', service: SERVICE_NAME });
}));

app.get('/metrics', metrics.metricsHandler);

// List dark stores (supports pagination & city filter)
app.get('/stores', asyncHandler(async (req, res) => {
  const limit = Math.min(Number.parseInt(req.query.limit || '50', 10) || 50, 500);
  const offset = Number.parseInt(req.query.offset || '0', 10) || 0;
  const search = (req.query.search || '').trim();

  let query = `SELECT id, name, city, zone, is_active FROM catalog.stores`;
  const params = [];
  if (search) {
    params.push(`%${search}%`);
    query += ` WHERE id ILIKE $1 OR name ILIKE $1 OR city ILIKE $1`;
  }
  params.push(limit, offset);
  query += ` ORDER BY CASE WHEN id ~ '^store_[0-9]+$' THEN SUBSTRING(id FROM 7)::int ELSE 999999 END, id LIMIT $${params.length - 1} OFFSET $${params.length}`;

  const { rows } = await pool.query(query, params);
  const countRes = await pool.query(`SELECT COUNT(*)::int AS total FROM catalog.stores`);
  res.json({ stores: rows, total: countRes.rows[0].total, limit, offset });
}));

// Primary Catalog Endpoint: serves CQRS read model cached in Redis.
// Continues serving cached catalog data even if DB/Inventory is slow or degraded.
app.get('/stores/:storeId/products', asyncHandler(async (req, res) => {
  const { storeId } = req.params;

  // 1. Try fresh Redis cache
  try {
    const cached = await redis.get(storeCacheKey(storeId));
    if (cached) {
      cacheHitsTotal.inc({ type: 'fresh' });
      const parsed = JSON.parse(cached);
      return res.json({ ...parsed, served_from: 'redis_cache' });
    }
  } catch (err) {
    logger.warn({ storeId, err: err.message }, 'Redis read failed; falling back to CQRS read model');
  }

  // 2. Cache miss -> query CQRS read model (never blocks on Inventory Service!)
  cacheHitsTotal.inc({ type: 'miss' });
  try {
    const data = await fetchStoreProductsFromReadModel(storeId);
    if (!data) {
      return res.status(404).json({ error: `Store ${storeId} not found`, code: 'STORE_NOT_FOUND' });
    }
    await setCache(storeId, data);
    return res.json(data);
  } catch (dbErr) {
    // 3. Graceful degradation: serve stale cache if read model is unavailable
    logger.error({ storeId, err: dbErr.message }, 'Read model query failed; attempting stale cache fallback');
    try {
      const stale = await redis.get(storeStaleKey(storeId));
      if (stale) {
        cacheHitsTotal.inc({ type: 'stale' });
        const parsed = JSON.parse(stale);
        return res.json({ ...parsed, served_from: 'redis_stale_cache', degraded: true });
      }
    } catch {
      // ignore redis fallback error
    }
    throw dbErr;
  }
}));

// Single product lookup (used by Checkout Service to determine authoritative price)
app.get('/products/:productId', asyncHandler(async (req, res) => {
  const { rows } = await pool.query(`SELECT * FROM catalog.products WHERE id = $1`, [req.params.productId]);
  if (rows.length === 0) {
    return res.status(404).json({ error: 'Product not found', code: 'PRODUCT_NOT_FOUND' });
  }
  return res.json(rows[0]);
}));

// Internal cache invalidation (e.g., called after eval setup)
app.post('/internal/cache/invalidate', internalAuthMiddleware, asyncHandler(async (req, res) => {
  const { store_id } = req.body || {};
  if (store_id) {
    await invalidateStoreCache(store_id);
  }
  res.json({ invalidated: true, store_id });
}));

app.use(createErrorHandler(logger));

// Kafka Consumer: projects Inventory events into CQRS read model & invalidates Redis cache
let consumerHandle = null;

async function startCatalogConsumer() {
  const kafka = createKafkaClient(SERVICE_NAME);
  try {
    consumerHandle = await startIdempotentConsumer({
      kafka,
      groupId: 'catalog-read-model-projector',
      topics: [TOPICS.INVENTORY_EVENTS],
      dlqTopic: TOPICS.DLQ_CATALOG,
      pool,
      processedTable: 'catalog.processed_events',
      logger,
      metrics,
      handler: async ({ event, client }) => {
        const p = event.payload;
        if (
          event.event_type === EVENT_TYPES.INVENTORY_RESERVED ||
          event.event_type === EVENT_TYPES.INVENTORY_CONFIRMED ||
          event.event_type === EVENT_TYPES.INVENTORY_RELEASED
        ) {
          const stockVersion = Number(p.stock_version || 0);
          const available = Number(p.available_stock ?? 0);
          const reserved = Number(p.reserved_stock ?? 0);
          const sold = Number(p.sold_stock ?? 0);

          // Monotonic version guard prevents out-of-order replay from regressing stock snapshot
          await client.query(
            `INSERT INTO catalog.store_product_read_model (
               store_id, product_id, available_stock, reserved_stock, sold_stock,
               last_event_id, stock_version, stock_as_of
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
             ON CONFLICT (store_id, product_id) DO UPDATE SET
               available_stock = CASE WHEN EXCLUDED.stock_version >= catalog.store_product_read_model.stock_version THEN EXCLUDED.available_stock ELSE catalog.store_product_read_model.available_stock END,
               reserved_stock  = CASE WHEN EXCLUDED.stock_version >= catalog.store_product_read_model.stock_version THEN EXCLUDED.reserved_stock ELSE catalog.store_product_read_model.reserved_stock END,
               sold_stock      = CASE WHEN EXCLUDED.stock_version >= catalog.store_product_read_model.stock_version THEN EXCLUDED.sold_stock ELSE catalog.store_product_read_model.sold_stock END,
               last_event_id   = CASE WHEN EXCLUDED.stock_version >= catalog.store_product_read_model.stock_version THEN EXCLUDED.last_event_id ELSE catalog.store_product_read_model.last_event_id END,
               stock_version   = GREATEST(catalog.store_product_read_model.stock_version, EXCLUDED.stock_version),
               stock_as_of     = NOW()`,
            [p.store_id, p.product_id, available, reserved, sold, event.event_id, stockVersion, event.occurred_at]
          );

          await invalidateStoreCache(p.store_id);
        }
      },
    });
    logger.info('Catalog CQRS event consumer started');
  } catch (err) {
    logger.error({ err: err.message }, 'Catalog Kafka consumer failed to start; retrying in 5s');
    setTimeout(() => {
      startCatalogConsumer().catch(() => {});
    }, 5000).unref();
  }
}

const server = app.listen(PORT, () => {
  logger.info({ port: PORT }, `${SERVICE_NAME} listening`);
  startCatalogConsumer();
});

async function shutdown() {
  logger.info('Shutting down catalog-service');
  server.close();
  if (consumerHandle) await consumerHandle.stop().catch(() => {});
  redis.disconnect();
  await pool.end().catch(() => {});
  process.exit(0);
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
