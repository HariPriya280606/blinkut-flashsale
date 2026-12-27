const { test, describe } = require('node:test');
const assert = require('node:assert/strict');
const {
  EVENT_TYPES,
  EVENT_TOPICS,
  buildEventEnvelope,
  validateEventEnvelope,
} = require('../../shared/src/events');

describe('Domain Event Envelopes & Schemas', () => {
  const samplePayloads = {
    [EVENT_TYPES.INVENTORY_RESERVED]: {
      reservation_id: 'res_1', store_id: 'store_1', product_id: 'product_1',
      user_id: 'user_1', qty: 1, available_stock: 9, reserved_stock: 1,
      expires_at: new Date().toISOString(),
    },
    [EVENT_TYPES.INVENTORY_RESERVATION_EXPIRED]: {
      reservation_id: 'res_1', store_id: 'store_1', product_id: 'product_1',
      user_id: 'user_1', qty: 1, expired_at: new Date().toISOString(),
    },
    [EVENT_TYPES.INVENTORY_CONFIRMED]: {
      reservation_id: 'res_1', order_id: 'order_1', store_id: 'store_1',
      product_id: 'product_1', qty: 1, available_stock: 9, reserved_stock: 0, sold_stock: 1,
    },
    [EVENT_TYPES.INVENTORY_RELEASED]: {
      reservation_id: 'res_1', store_id: 'store_1', product_id: 'product_1',
      qty: 1, reason: 'PAYMENT_FAILED', available_stock: 10, reserved_stock: 0,
    },
    [EVENT_TYPES.ORDER_CREATED]: {
      order_id: 'order_1', user_id: 'user_1', reservation_id: 'res_1',
      store_id: 'store_1', product_id: 'product_1', qty: 1, amount: 79900, currency: 'INR', status: 'PAYMENT_PENDING',
    },
    [EVENT_TYPES.PAYMENT_REQUESTED]: {
      order_id: 'order_1', user_id: 'user_1', reservation_id: 'res_1',
      amount: 79900, currency: 'INR', idempotency_key: 'charge:order_1',
    },
    [EVENT_TYPES.PAYMENT_SUCCEEDED]: {
      payment_id: 'pay_1', order_id: 'order_1', reservation_id: 'res_1',
      amount: 79900, currency: 'INR', provider_ref: 'mock_123',
    },
    [EVENT_TYPES.PAYMENT_FAILED]: {
      payment_id: 'pay_1', order_id: 'order_1', reservation_id: 'res_1',
      amount: 79900, currency: 'INR', reason: 'DECLINED',
    },
    [EVENT_TYPES.ORDER_CONFIRMED]: {
      order_id: 'order_1', user_id: 'user_1', reservation_id: 'res_1',
      store_id: 'store_1', product_id: 'product_1', qty: 1, payment_id: 'pay_1', status: 'CONFIRMED',
    },
    [EVENT_TYPES.ORDER_CANCELLED]: {
      order_id: 'order_1', user_id: 'user_1', reservation_id: 'res_1',
      store_id: 'store_1', product_id: 'product_1', qty: 1, reason: 'DECLINED', status: 'CANCELLED',
    },
  };

  test('all 10 required events build valid envelopes and map to Kafka topics', () => {
    const allTypes = Object.values(EVENT_TYPES);
    assert.equal(allTypes.length, 10);

    for (const type of allTypes) {
      assert.ok(EVENT_TOPICS[type], `Missing topic mapping for ${type}`);
      const env = buildEventEnvelope({
        eventType: type,
        aggregateId: 'agg_1',
        partitionKey: 'store_1:product_1',
        payload: samplePayloads[type],
      });
      const validation = validateEventEnvelope(env);
      assert.equal(validation.valid, true, `${type} failed validation: ${validation.reason}`);
      assert.equal(env.version, 1);
      assert.ok(env.event_id);
      assert.ok(env.occurred_at);
      assert.ok(env.correlation_id);
    }
  });

  test('rejects envelopes missing required payload fields', () => {
    assert.throws(() => {
      buildEventEnvelope({
        eventType: EVENT_TYPES.INVENTORY_RESERVED,
        aggregateId: 'store_1:product_1',
        payload: { store_id: 'store_1' },
      });
    }, /missing required payload fields/);
  });
});
