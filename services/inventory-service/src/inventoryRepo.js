const { v4: uuidv4 } = require('uuid');
const {
  withTransaction,
  insertOutboxEvent,
  EVENT_TYPES,
} = require('@blinkut/shared');

const OUTBOX_TABLE = 'inventory.outbox_events';

function makeError(message, statusCode, code) {
  const err = new Error(message);
  err.statusCode = statusCode;
  err.code = code;
  return err;
}

/**
 * Atomically reserves stock using conditional UPDATE inside a PostgreSQL transaction.
 * Guarantees ZERO OVERSELLING even under thousands of concurrent requests.
 */
async function reserveStock({
  pool,
  storeId,
  productId,
  userId,
  qty,
  ttlSeconds = 300,
  idempotencyKey = null,
  correlationId = null,
}) {
  if (!Number.isInteger(qty) || qty <= 0) {
    throw makeError('qty must be a positive integer', 400, 'INVALID_QUANTITY');
  }

  return withTransaction(pool, async (client) => {
    // 1. Idempotency check if key provided
    if (idempotencyKey) {
      const existing = await client.query(
        `SELECT * FROM inventory.reservations
         WHERE user_id = $1 AND idempotency_key = $2`,
        [userId, idempotencyKey]
      );
      if (existing.rowCount > 0) {
        return {
          reservation: existing.rows[0],
          idempotent_replay: true,
        };
      }
    }

    // 2. Single-statement atomic conditional UPDATE — acquires row lock on (store_id, product_id)
    const updateRes = await client.query(
      `UPDATE inventory.inventory_items
       SET available_stock = available_stock - $3,
           reserved_stock  = reserved_stock + $3,
           version         = version + 1,
           updated_at      = NOW()
       WHERE store_id = $1
         AND product_id = $2
         AND available_stock >= $3
       RETURNING store_id, product_id, available_stock, reserved_stock, sold_stock, version`,
      [storeId, productId, qty]
    );

    if (updateRes.rowCount === 0) {
      // Distinguish between missing SKU vs sold out
      const existsRes = await client.query(
        `SELECT available_stock FROM inventory.inventory_items WHERE store_id = $1 AND product_id = $2`,
        [storeId, productId]
      );
      if (existsRes.rowCount === 0) {
        throw makeError(`Product ${productId} not found in store ${storeId}`, 404, 'SKU_NOT_FOUND');
      }
      throw makeError(
        `Insufficient stock for ${productId} in ${storeId} (available: ${existsRes.rows[0].available_stock}, requested: ${qty})`,
        409,
        'SOLD_OUT'
      );
    }

    const stock = updateRes.rows[0];
    const reservationId = `res_${uuidv4()}`;
    const expiresAt = new Date(Date.now() + ttlSeconds * 1000).toISOString();

    // 3. Record reservation
    const resInsert = await client.query(
      `INSERT INTO inventory.reservations (
         id, store_id, product_id, user_id, qty, status, idempotency_key, expires_at
       ) VALUES ($1, $2, $3, $4, $5, 'ACTIVE', $6, $7)
       RETURNING *`,
      [reservationId, storeId, productId, userId, qty, idempotencyKey, expiresAt]
    );

    const reservation = resInsert.rows[0];

    // 4. Write InventoryReserved event into transactional outbox in SAME transaction
    await insertOutboxEvent(client, OUTBOX_TABLE, {
      eventType: EVENT_TYPES.INVENTORY_RESERVED,
      aggregateId: `${storeId}:${productId}`,
      partitionKey: `${storeId}:${productId}`,
      correlationId,
      payload: {
        reservation_id: reservation.id,
        store_id: storeId,
        product_id: productId,
        user_id: userId,
        qty,
        available_stock: stock.available_stock,
        reserved_stock: stock.reserved_stock,
        sold_stock: stock.sold_stock,
        stock_version: Number(stock.version),
        expires_at: new Date(reservation.expires_at).toISOString(),
      },
    });

    return {
      reservation,
      stock,
      idempotent_replay: false,
    };
  });
}

/**
 * Idempotently confirms a reservation when payment succeeds.
 * Acquires FOR UPDATE row lock on reservation to serialize against Expiration Worker.
 * If the reservation expired before a delayed webhook arrived, attempts atomic late-capture.
 */
async function confirmReservation({ pool, reservationId, orderId = null, correlationId = null }) {
  return withTransaction(pool, async (client) => {
    const resQuery = await client.query(
      `SELECT * FROM inventory.reservations WHERE id = $1 FOR UPDATE`,
      [reservationId]
    );
    if (resQuery.rowCount === 0) {
      throw makeError(`Reservation ${reservationId} not found`, 404, 'RESERVATION_NOT_FOUND');
    }

    const r = resQuery.rows[0];

    // Idempotent replay
    if (r.status === 'CONFIRMED' || r.status === 'CONFIRMED_LATE') {
      return {
        reservation: r,
        already_confirmed: true,
        late_capture: r.status === 'CONFIRMED_LATE',
      };
    }

    if (r.status === 'ACTIVE') {
      // Normal confirmation path: move qty from reserved_stock -> sold_stock
      const stockRes = await client.query(
        `UPDATE inventory.inventory_items
         SET reserved_stock = reserved_stock - $3,
             sold_stock     = sold_stock + $3,
             version        = version + 1,
             updated_at     = NOW()
         WHERE store_id = $1
           AND product_id = $2
           AND reserved_stock >= $3
         RETURNING available_stock, reserved_stock, sold_stock, version`,
        [r.store_id, r.product_id, r.qty]
      );

      if (stockRes.rowCount === 0) {
        throw makeError('Invariant violation: reserved_stock lower than reservation qty', 500, 'INVENTORY_INVARIANT_ERROR');
      }

      const updatedRes = await client.query(
        `UPDATE inventory.reservations
         SET status = 'CONFIRMED',
             order_id = COALESCE(order_id, $2),
             confirmed_at = NOW(),
             updated_at = NOW()
         WHERE id = $1
         RETURNING *`,
        [reservationId, orderId]
      );

      const stock = stockRes.rows[0];
      await insertOutboxEvent(client, OUTBOX_TABLE, {
        eventType: EVENT_TYPES.INVENTORY_CONFIRMED,
        aggregateId: `${r.store_id}:${r.product_id}`,
        partitionKey: `${r.store_id}:${r.product_id}`,
        correlationId,
        payload: {
          reservation_id: r.id,
          order_id: orderId || r.order_id || '',
          store_id: r.store_id,
          product_id: r.product_id,
          qty: r.qty,
          available_stock: stock.available_stock,
          reserved_stock: stock.reserved_stock,
          sold_stock: stock.sold_stock,
          stock_version: Number(stock.version),
          late_capture: false,
        },
      });

      return {
        reservation: updatedRes.rows[0],
        stock,
        already_confirmed: false,
        late_capture: false,
      };
    }

    // Late payment after TTL expiration or release — attempt safe atomic re-acquisition from available_stock
    const lateStockRes = await client.query(
      `UPDATE inventory.inventory_items
       SET available_stock = available_stock - $3,
           sold_stock      = sold_stock + $3,
           version         = version + 1,
           updated_at      = NOW()
       WHERE store_id = $1
         AND product_id = $2
         AND available_stock >= $3
       RETURNING available_stock, reserved_stock, sold_stock, version`,
      [r.store_id, r.product_id, r.qty]
    );

    if (lateStockRes.rowCount === 0) {
      throw makeError(
        `Reservation ${reservationId} expired and product is now sold out`,
        409,
        'RESERVATION_EXPIRED_SOLD_OUT'
      );
    }

    const updatedRes = await client.query(
      `UPDATE inventory.reservations
       SET status = 'CONFIRMED_LATE',
           order_id = COALESCE(order_id, $2),
           confirmed_at = NOW(),
           updated_at = NOW()
       WHERE id = $1
       RETURNING *`,
      [reservationId, orderId]
    );

    const stock = lateStockRes.rows[0];
    await insertOutboxEvent(client, OUTBOX_TABLE, {
      eventType: EVENT_TYPES.INVENTORY_CONFIRMED,
      aggregateId: `${r.store_id}:${r.product_id}`,
      partitionKey: `${r.store_id}:${r.product_id}`,
      correlationId,
      payload: {
        reservation_id: r.id,
        order_id: orderId || r.order_id || '',
        store_id: r.store_id,
        product_id: r.product_id,
        qty: r.qty,
        available_stock: stock.available_stock,
        reserved_stock: stock.reserved_stock,
        sold_stock: stock.sold_stock,
        stock_version: Number(stock.version),
        late_capture: true,
      },
    });

    return {
      reservation: updatedRes.rows[0],
      stock,
      already_confirmed: false,
      late_capture: true,
    };
  });
}

/**
 * Idempotently releases an ACTIVE reservation (e.g. payment failed or user cancelled).
 */
async function releaseReservation({ pool, reservationId, reason = 'PAYMENT_FAILED', correlationId = null }) {
  return withTransaction(pool, async (client) => {
    const resQuery = await client.query(
      `SELECT * FROM inventory.reservations WHERE id = $1 FOR UPDATE`,
      [reservationId]
    );
    if (resQuery.rowCount === 0) {
      throw makeError(`Reservation ${reservationId} not found`, 404, 'RESERVATION_NOT_FOUND');
    }

    const r = resQuery.rows[0];

    if (r.status === 'RELEASED' || r.status === 'EXPIRED') {
      return {
        reservation: r,
        already_released: true,
      };
    }

    if (r.status === 'CONFIRMED' || r.status === 'CONFIRMED_LATE') {
      throw makeError(`Reservation ${reservationId} is already confirmed`, 409, 'RESERVATION_ALREADY_CONFIRMED');
    }

    const stockRes = await client.query(
      `UPDATE inventory.inventory_items
       SET available_stock = available_stock + $3,
           reserved_stock  = reserved_stock - $3,
           version         = version + 1,
           updated_at      = NOW()
       WHERE store_id = $1
         AND product_id = $2
         AND reserved_stock >= $3
       RETURNING available_stock, reserved_stock, sold_stock, version`,
      [r.store_id, r.product_id, r.qty]
    );

    const updatedRes = await client.query(
      `UPDATE inventory.reservations
       SET status = 'RELEASED',
           release_reason = $2,
           released_at = NOW(),
           updated_at = NOW()
       WHERE id = $1
       RETURNING *`,
      [reservationId, reason]
    );

    const stock = stockRes.rows[0];
    await insertOutboxEvent(client, OUTBOX_TABLE, {
      eventType: EVENT_TYPES.INVENTORY_RELEASED,
      aggregateId: `${r.store_id}:${r.product_id}`,
      partitionKey: `${r.store_id}:${r.product_id}`,
      correlationId,
      payload: {
        reservation_id: r.id,
        store_id: r.store_id,
        product_id: r.product_id,
        qty: r.qty,
        reason,
        available_stock: stock.available_stock,
        reserved_stock: stock.reserved_stock,
        sold_stock: stock.sold_stock,
        stock_version: Number(stock.version),
      },
    });

    return {
      reservation: updatedRes.rows[0],
      stock,
      already_released: false,
    };
  });
}

/**
 * Expires a batch of ACTIVE reservations past TTL using FOR UPDATE SKIP LOCKED.
 * Safe for multiple horizontal Inventory Service replicas running concurrently!
 */
async function expireReservationsBatch({ pool, batchSize = 100 }) {
  return withTransaction(pool, async (client) => {
    const expiredCandidates = await client.query(
      `SELECT *
       FROM inventory.reservations
       WHERE status = 'ACTIVE' AND expires_at <= NOW()
       ORDER BY expires_at ASC
       LIMIT $1
       FOR UPDATE SKIP LOCKED`,
      [batchSize]
    );

    const expired = [];
    for (const r of expiredCandidates.rows) {
      const stockRes = await client.query(
        `UPDATE inventory.inventory_items
         SET available_stock = available_stock + $3,
             reserved_stock  = reserved_stock - $3,
             version         = version + 1,
             updated_at      = NOW()
         WHERE store_id = $1
           AND product_id = $2
           AND reserved_stock >= $3
         RETURNING available_stock, reserved_stock, sold_stock, version`,
        [r.store_id, r.product_id, r.qty]
      );

      if (stockRes.rowCount === 0) {
        continue;
      }

      const nowIso = new Date().toISOString();
      await client.query(
        `UPDATE inventory.reservations
         SET status = 'EXPIRED',
             release_reason = 'TTL_EXPIRED',
             expired_at = NOW(),
             released_at = NOW(),
             updated_at = NOW()
         WHERE id = $1`,
        [r.id]
      );

      const stock = stockRes.rows[0];

      await insertOutboxEvent(client, OUTBOX_TABLE, {
        eventType: EVENT_TYPES.INVENTORY_RESERVATION_EXPIRED,
        aggregateId: `${r.store_id}:${r.product_id}`,
        partitionKey: `${r.store_id}:${r.product_id}`,
        payload: {
          reservation_id: r.id,
          store_id: r.store_id,
          product_id: r.product_id,
          user_id: r.user_id,
          qty: r.qty,
          expired_at: nowIso,
        },
      });

      await insertOutboxEvent(client, OUTBOX_TABLE, {
        eventType: EVENT_TYPES.INVENTORY_RELEASED,
        aggregateId: `${r.store_id}:${r.product_id}`,
        partitionKey: `${r.store_id}:${r.product_id}`,
        payload: {
          reservation_id: r.id,
          store_id: r.store_id,
          product_id: r.product_id,
          qty: r.qty,
          reason: 'TTL_EXPIRED',
          available_stock: stock.available_stock,
          reserved_stock: stock.reserved_stock,
          sold_stock: stock.sold_stock,
          stock_version: Number(stock.version),
        },
      });

      expired.push(r.id);
    }

    return expired;
  });
}

async function getReservationById(pool, reservationId) {
  const res = await pool.query(`SELECT * FROM inventory.reservations WHERE id = $1`, [reservationId]);
  return res.rows[0] || null;
}

async function getStock(pool, storeId, productId) {
  const res = await pool.query(
    `SELECT * FROM inventory.inventory_items WHERE store_id = $1 AND product_id = $2`,
    [storeId, productId]
  );
  return res.rows[0] || null;
}

async function getOversellAudit(pool) {
  const res = await pool.query(`
    SELECT
      COUNT(*)::int AS total_skus,
      COALESCE(SUM(CASE WHEN available_stock < 0 OR reserved_stock < 0 OR sold_stock < 0 THEN 1 ELSE 0 END), 0)::int AS negative_stock_count,
      COALESCE(SUM(CASE WHEN (available_stock + reserved_stock + sold_stock) > initial_stock THEN 1 ELSE 0 END), 0)::int AS oversold_sku_count,
      COALESCE(SUM(initial_stock), 0)::int AS total_initial_units,
      COALESCE(SUM(available_stock), 0)::int AS total_available_units,
      COALESCE(SUM(reserved_stock), 0)::int AS total_reserved_units,
      COALESCE(SUM(sold_stock), 0)::int AS total_sold_units
    FROM inventory.inventory_items
  `);
  return res.rows[0];
}

async function evalResetStock({ pool, storeId, productId, stock }) {
  return withTransaction(pool, async (client) => {
    // Ensure store & product exist in catalog tables so read model stays consistent
    await client.query(
      `INSERT INTO catalog.stores (id, name, city, zone)
       VALUES ($1, $2, 'EvalCity', 'Central')
       ON CONFLICT (id) DO NOTHING`,
      [storeId, `Blinkut Dark Store ${storeId}`]
    );
    await client.query(
      `INSERT INTO catalog.products (id, sku, name, description, category, price_cents, currency, is_flash_sale)
       VALUES ($1, $2, $3, 'Flash sale evaluation item', 'Flash Sale', 49900, 'INR', TRUE)
       ON CONFLICT (id) DO NOTHING`,
      [productId, `EVAL-${productId.toUpperCase()}`, `Flash Product ${productId}`]
    );

    // Clear active reservations for this store/product to guarantee deterministic eval run
    await client.query(
      `DELETE FROM inventory.reservations WHERE store_id = $1 AND product_id = $2`,
      [storeId, productId]
    );

    const inv = await client.query(
      `INSERT INTO inventory.inventory_items (store_id, product_id, initial_stock, available_stock, reserved_stock, sold_stock, version, updated_at)
       VALUES ($1, $2, $3, $3, 0, 0, 1, NOW())
       ON CONFLICT (store_id, product_id) DO UPDATE SET
         initial_stock = $3,
         available_stock = $3,
         reserved_stock = 0,
         sold_stock = 0,
         version = inventory.inventory_items.version + 1,
         updated_at = NOW()
       RETURNING *`,
      [storeId, productId, stock]
    );

    await client.query(
      `INSERT INTO catalog.store_product_read_model (store_id, product_id, available_stock, reserved_stock, sold_stock, stock_version, stock_as_of)
       VALUES ($1, $2, $3, 0, 0, $4, NOW())
       ON CONFLICT (store_id, product_id) DO UPDATE SET
         available_stock = $3,
         reserved_stock = 0,
         sold_stock = 0,
         stock_version = $4,
         stock_as_of = NOW()`,
      [storeId, productId, stock, inv.rows[0].version]
    );

    return inv.rows[0];
  });
}

module.exports = {
  reserveStock,
  confirmReservation,
  releaseReservation,
  expireReservationsBatch,
  getReservationById,
  getStock,
  getOversellAudit,
  evalResetStock,
};
