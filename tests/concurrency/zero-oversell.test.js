const { test, describe } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const {
  reserveStock,
  confirmReservation,
  releaseReservation,
  expireReservationsBatch,
  evalResetStock,
  getStock,
  getOversellAudit,
} = require('../../services/inventory-service/src/inventoryRepo');

const DATABASE_URL = process.env.DATABASE_URL || 'postgres://blinkut:blinkut_pass@localhost:5432/blinkut';

async function canConnectDb() {
  const pool = new Pool({ connectionString: DATABASE_URL, connectionTimeoutMillis: 2000 });
  try {
    await pool.query('SELECT 1');
    return pool;
  } catch {
    await pool.end().catch(() => {});
    return null;
  }
}

describe('Inventory Zero-Oversell Concurrency Tests (PostgreSQL)', () => {
  test('100 simultaneous buyers for stock=10 -> exactly 10 succeed, 0 oversell', async (t) => {
    const pool = await canConnectDb();
    if (!pool) {
      t.skip('PostgreSQL not reachable at DATABASE_URL; run with docker compose up postgres to execute DB concurrency test');
      return;
    }

    try {
      const storeId = 'store_conc_test';
      const productId = 'product_conc_test';
      await evalResetStock({ pool, storeId, productId, stock: 10 });

      // Fire 100 concurrent reservation attempts simultaneously
      const attempts = Array.from({ length: 100 }, (_, i) =>
        reserveStock({
          pool,
          storeId,
          productId,
          userId: `conc_user_${i + 1}`,
          qty: 1,
          ttlSeconds: 60,
        })
      );

      const results = await Promise.allSettled(attempts);
      const fulfilled = results.filter((r) => r.status === 'fulfilled');
      const soldOut = results.filter((r) => r.status === 'rejected' && r.reason.statusCode === 409);

      assert.equal(fulfilled.length, 10, `Expected exactly 10 reservations, got ${fulfilled.length}`);
      assert.equal(soldOut.length, 90, `Expected 90 SOLD_OUT (409), got ${soldOut.length}`);

      const stock = await getStock(pool, storeId, productId);
      assert.equal(stock.available_stock, 0);
      assert.equal(stock.reserved_stock, 10);
      assert.equal(stock.sold_stock, 0);

      // Idempotent confirmation twice on same reservation
      const resId = fulfilled[0].value.reservation.id;
      const c1 = await confirmReservation({ pool, reservationId: resId, orderId: 'order_idem_1' });
      const c2 = await confirmReservation({ pool, reservationId: resId, orderId: 'order_idem_1' });
      assert.equal(c1.already_confirmed, false);
      assert.equal(c2.already_confirmed, true);

      // Idempotent release twice on another reservation
      const relId = fulfilled[1].value.reservation.id;
      const r1 = await releaseReservation({ pool, reservationId: relId, reason: 'PAYMENT_FAILED' });
      const r2 = await releaseReservation({ pool, reservationId: relId, reason: 'PAYMENT_FAILED' });
      assert.equal(r1.already_released, false);
      assert.equal(r2.already_released, true);

      // Final stock accounting must balance exactly
      const stockAfter = await getStock(pool, storeId, productId);
      assert.equal(stockAfter.available_stock, 1);
      assert.equal(stockAfter.reserved_stock, 8);
      assert.equal(stockAfter.sold_stock, 1);
      assert.equal(
        stockAfter.available_stock + stockAfter.reserved_stock + stockAfter.sold_stock,
        10
      );

      // Expiration vs confirmation race check
      const expRes = fulfilled[2].value.reservation.id;
      await pool.query(`UPDATE inventory.reservations SET expires_at = NOW() - INTERVAL '10 seconds' WHERE id = $1`, [expRes]);
      const [expiredBatch, confirmRace] = await Promise.allSettled([
        expireReservationsBatch({ pool, batchSize: 100 }),
        confirmReservation({ pool, reservationId: expRes, orderId: 'order_race_1' }),
      ]);
      assert.equal(expiredBatch.status, 'fulfilled');
      assert.equal(confirmRace.status, 'fulfilled');

      const audit = await getOversellAudit(pool);
      assert.equal(audit.negative_stock_count, 0);
      assert.equal(audit.oversold_sku_count, 0);
    } finally {
      await pool.end();
    }
  });
});
