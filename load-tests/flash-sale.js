import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

/**
 * Blinkut Flash Sale — k6 Load Test Script
 * Target: 3,000 RPS against limited inventory to verify ZERO OVERSELLING
 * and graceful spike protection (409 sold out / 429 load shedding with Retry-After).
 *
 * Usage:
 *   k6 run load-tests/flash-sale.js
 *   k6 run -e BASE_URL=http://localhost:3000 -e TARGET_RPS=3000 -e INITIAL_STOCK=100 load-tests/flash-sale.js
 */

const BASE_URL = __ENV.BASE_URL || 'http://localhost:3000';
const STORE_ID = __ENV.STORE_ID || 'store_1';
const PRODUCT_ID = __ENV.PRODUCT_ID || 'product_1';
const INITIAL_STOCK = Number(__ENV.INITIAL_STOCK || 100);
const TARGET_RPS = Number(__ENV.TARGET_RPS || 3000);
const DURATION = __ENV.DURATION || '20s';

const reservationsSucceeded = new Counter('reservations_succeeded');
const reservationsSoldOut = new Counter('reservations_sold_out');
const reservationsShed429 = new Counter('reservations_shed_429');
const checkoutsSucceeded = new Counter('checkouts_succeeded');
const unexpectedErrors = new Counter('unexpected_errors');

export const options = {
  scenarios: {
    flash_sale_spike: {
      executor: 'constant-arrival-rate',
      rate: TARGET_RPS,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 300,
      maxVUs: 1200,
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<2000'],
  },
};

export function setup() {
  const setupRes = http.post(
    `${BASE_URL}/api/eval/setup`,
    JSON.stringify({
      store_id: STORE_ID,
      product_id: PRODUCT_ID,
      stock: INITIAL_STOCK,
      users: 500,
    }),
    { headers: { 'Content-Type': 'application/json' } }
  );

  check(setupRes, { 'eval setup succeeded (200)': (r) => r.status === 200 });
  const body = setupRes.json();
  return {
    users: body.users || [],
    initialStock: INITIAL_STOCK,
  };
}

export default function (data) {
  if (!data.users || data.users.length === 0) {
    sleep(0.1);
    return;
  }

  const user = data.users[(__VU + __ITER) % data.users.length];
  const headers = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${user.token}`,
  };

  // Mix of high-volume catalog reads & flash-sale reservation attempts
  const roll = Math.random();
  if (roll < 0.25) {
    const catRes = http.get(`${BASE_URL}/api/stores/${STORE_ID}/products`);
    check(catRes, { 'catalog read 200 or 429': (r) => r.status === 200 || r.status === 429 });
    return;
  }

  const res = http.post(
    `${BASE_URL}/api/cart/reserve`,
    JSON.stringify({
      store_id: STORE_ID,
      product_id: PRODUCT_ID,
      qty: 1,
    }),
    { headers }
  );

  if (res.status === 201 || res.status === 200) {
    reservationsSucceeded.add(1);
    const reservationId = res.json('reservation_id');
    if (reservationId) {
      const checkoutRes = http.post(
        `${BASE_URL}/api/checkout`,
        JSON.stringify({ reservation_id: reservationId }),
        {
          headers: {
            ...headers,
            'Idempotency-Key': `k6_${user.id}_${__VU}_${__ITER}`,
          },
        }
      );
      if (checkoutRes.status === 201 || checkoutRes.status === 200) {
        checkoutsSucceeded.add(1);
      } else if (checkoutRes.status !== 429) {
        unexpectedErrors.add(1);
      }
    }
  } else if (res.status === 409) {
    reservationsSoldOut.add(1);
  } else if (res.status === 429) {
    reservationsShed429.add(1);
    check(res, { '429 includes Retry-After header': (r) => Boolean(r.headers['Retry-After']) });
  } else {
    unexpectedErrors.add(1);
  }
}

export function teardown(data) {
  const auditRes = http.get(`${BASE_URL}/api/audit/oversell`);
  if (auditRes.status === 200) {
    const audit = auditRes.json();
    const oversellCount = (audit.negative_stock_count || 0) + (audit.oversold_sku_count || 0);
    console.log(
      `\n=== ZERO-OVERSELL AUDIT ===\nInitial stock: ${data.initialStock}\nTotal SKUs: ${audit.total_skus}\nOversell count: ${oversellCount}\nVerified: ${audit.zero_oversell_verified}\n`
    );
  }
}

export function handleSummary(data) {
  const succeeded = data.metrics.reservations_succeeded?.values?.count || 0;
  const soldOut = data.metrics.reservations_sold_out?.values?.count || 0;
  const shed429 = data.metrics.reservations_shed_429?.values?.count || 0;
  const checkouts = data.metrics.checkouts_succeeded?.values?.count || 0;
  const rps = data.metrics.http_reqs?.values?.rate || 0;
  const avgMs = data.metrics.http_req_duration?.values?.avg || 0;
  const p95Ms = data.metrics.http_req_duration?.values?.['p(95)'] || 0;
  const errCount = data.metrics.unexpected_errors?.values?.count || 0;
  const totalReqs = data.metrics.http_reqs?.values?.count || 1;
  const oversell = Math.max(0, succeeded - INITIAL_STOCK);

  const report = {
    measured_at: new Date().toISOString(),
    target_rps: TARGET_RPS,
    achieved_rps: Number(rps.toFixed(2)),
    total_requests: totalReqs,
    avg_response_time_ms: Number(avgMs.toFixed(2)),
    p95_latency_ms: Number(p95Ms.toFixed(2)),
    unexpected_error_count: errCount,
    unexpected_error_rate_pct: Number(((errCount / totalReqs) * 100).toFixed(3)),
    initial_stock: INITIAL_STOCK,
    successful_reservations: succeeded,
    sold_out_409: soldOut,
    load_shed_429: shed429,
    checkouts_created: checkouts,
    oversell_count: oversell,
  };

  return {
    stdout: `\n=== BLINKUT FLASH SALE K6 REPORT ===\n${JSON.stringify(report, null, 2)}\n`,
    'load-tests/results/summary.json': JSON.stringify(report, null, 2),
  };
}
