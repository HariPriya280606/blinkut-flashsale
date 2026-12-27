const { test, describe } = require('node:test');
const assert = require('node:assert/strict');
const { signWebhookPayload } = require('../../shared/src/signature');

const BASE_URL = process.env.API_GATEWAY_URL || 'http://localhost:3000';
const WEBHOOK_SECRET = process.env.PAYMENT_WEBHOOK_SECRET || 'whsec_aiopen_r2_test';

async function isGatewayUp() {
  try {
    const resp = await fetch(`${BASE_URL}/health`, { signal: AbortSignal.timeout(2000) });
    return resp.ok;
  } catch {
    return false;
  }
}

describe('End-to-End Mandatory API Contracts', () => {
  test('eval setup, catalog, reserve, idempotent checkout, signed webhook, order CONFIRMED, and 100-user zero-oversell', async (t) => {
    if (!(await isGatewayUp())) {
      t.skip(`API Gateway not reachable at ${BASE_URL}; start stack via docker compose up to execute integration tests`);
      return;
    }

    // 1. POST /api/eval/setup
    const setupResp = await fetch(`${BASE_URL}/api/eval/setup`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ store_id: 'store_eval_1', product_id: 'product_eval_1', stock: 10, users: 100 }),
    });
    assert.equal(setupResp.status, 200);
    const setup = await setupResp.json();
    assert.equal(setup.users.length, 100);
    const [u0] = setup.users;

    // 2. GET /api/stores/:storeId/products
    const catResp = await fetch(`${BASE_URL}/api/stores/store_eval_1/products`);
    assert.equal(catResp.status, 200);
    const cat = await catResp.json();
    assert.ok(Array.isArray(cat.products));

    // 3. POST /api/cart/reserve (single user)
    const reserveResp = await fetch(`${BASE_URL}/api/cart/reserve`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${u0.token}`,
      },
      body: JSON.stringify({ store_id: 'store_eval_1', product_id: 'product_eval_1', qty: 1 }),
    });
    assert.equal(reserveResp.status, 201);
    const reserved = await reserveResp.json();
    assert.ok(reserved.reservation_id);

    // 4. POST /api/checkout requires Idempotency-Key
    const noKeyResp = await fetch(`${BASE_URL}/api/checkout`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${u0.token}` },
      body: JSON.stringify({ reservation_id: reserved.reservation_id }),
    });
    assert.equal(noKeyResp.status, 400);

    // 5. POST /api/checkout with Idempotency-Key (replayed twice -> same order ID)
    const idemKey = `eval_idem_${Date.now()}`;
    const c1Resp = await fetch(`${BASE_URL}/api/checkout`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${u0.token}`,
        'Idempotency-Key': idemKey,
        'x-mock-payment': 'delay',
      },
      body: JSON.stringify({ reservation_id: reserved.reservation_id }),
    });
    assert.equal(c1Resp.status, 201);
    const order1 = await c1Resp.json();
    assert.ok(order1.id);

    const c2Resp = await fetch(`${BASE_URL}/api/checkout`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${u0.token}`,
        'Idempotency-Key': idemKey,
      },
      body: JSON.stringify({ reservation_id: reserved.reservation_id }),
    });
    const order2 = await c2Resp.json();
    assert.equal(order2.id, order1.id);

    // 6. POST /api/payments/webhook rejects invalid signature with 401
    const badWh = await fetch(`${BASE_URL}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Signature': 't=1700000000,v1=deadbeef' },
      body: JSON.stringify({ event: 'PaymentSucceeded', order_id: order1.id }),
    });
    assert.equal(badWh.status, 401);

    // 7. POST /api/payments/webhook accepts valid HMAC-SHA256 signature & confirms order
    const whBody = JSON.stringify({
      event: 'PaymentSucceeded',
      order_id: order1.id,
      reservation_id: reserved.reservation_id,
    });
    const signed = signWebhookPayload(whBody, WEBHOOK_SECRET);
    const goodWh = await fetch(`${BASE_URL}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Signature': signed.header },
      body: whBody,
    });
    assert.equal(goodWh.status, 200);

    // 8. GET /api/orders/:id returns status CONFIRMED
    const getOrderResp = await fetch(`${BASE_URL}/api/orders/${order1.id}`, {
      headers: { Authorization: `Bearer ${u0.token}` },
    });
    assert.equal(getOrderResp.status, 200);
    const finalOrder = await getOrderResp.json();
    assert.equal(finalOrder.status, 'CONFIRMED');

    // 9. Reset and run 100 concurrent reservation requests for stock=10 -> max 10 succeed!
    await fetch(`${BASE_URL}/api/eval/setup`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ store_id: 'store_eval_race', product_id: 'product_eval_race', stock: 10, users: 100 }),
    });
    const raceSetup = await (await fetch(`${BASE_URL}/api/eval/setup`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ store_id: 'store_eval_race', product_id: 'product_eval_race', stock: 10, users: 100 }),
    })).json();

    const burst = await Promise.all(
      raceSetup.users.map((u) =>
        fetch(`${BASE_URL}/api/cart/reserve`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${u.token}` },
          body: JSON.stringify({ store_id: 'store_eval_race', product_id: 'product_eval_race', qty: 1 }),
        })
      )
    );
    const successes = burst.filter((r) => r.status === 201 || r.status === 200).length;
    assert.ok(successes <= 10, `OVERSELL DETECTED: ${successes} succeeded for stock=10`);
    assert.equal(successes, 10, `Expected 10 successes when stock=10, got ${successes}`);

    const audit = await (await fetch(`${BASE_URL}/api/audit/oversell`)).json();
    assert.equal(audit.zero_oversell_verified, true);
  });
});
