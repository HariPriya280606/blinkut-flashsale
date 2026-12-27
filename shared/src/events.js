const { v4: uuidv4 } = require('uuid');
const { getCorrelationId } = require('./logger');

const TOPICS = {
  INVENTORY_EVENTS: 'inventory.events',
  ORDERS_EVENTS: 'orders.events',
  PAYMENTS_EVENTS: 'payments.events',
  DLQ_CATALOG: 'dlq.catalog',
  DLQ_CHECKOUT: 'dlq.checkout',
  DLQ_NOTIFICATIONS: 'dlq.notifications',
};

const EVENT_TYPES = {
  INVENTORY_RESERVED: 'InventoryReserved',
  INVENTORY_RESERVATION_EXPIRED: 'InventoryReservationExpired',
  INVENTORY_CONFIRMED: 'InventoryConfirmed',
  INVENTORY_RELEASED: 'InventoryReleased',
  ORDER_CREATED: 'OrderCreated',
  PAYMENT_REQUESTED: 'PaymentRequested',
  PAYMENT_SUCCEEDED: 'PaymentSucceeded',
  PAYMENT_FAILED: 'PaymentFailed',
  ORDER_CONFIRMED: 'OrderConfirmed',
  ORDER_CANCELLED: 'OrderCancelled',
};

const EVENT_TOPICS = {
  [EVENT_TYPES.INVENTORY_RESERVED]: TOPICS.INVENTORY_EVENTS,
  [EVENT_TYPES.INVENTORY_RESERVATION_EXPIRED]: TOPICS.INVENTORY_EVENTS,
  [EVENT_TYPES.INVENTORY_CONFIRMED]: TOPICS.INVENTORY_EVENTS,
  [EVENT_TYPES.INVENTORY_RELEASED]: TOPICS.INVENTORY_EVENTS,
  [EVENT_TYPES.ORDER_CREATED]: TOPICS.ORDERS_EVENTS,
  [EVENT_TYPES.PAYMENT_REQUESTED]: TOPICS.ORDERS_EVENTS,
  [EVENT_TYPES.ORDER_CONFIRMED]: TOPICS.ORDERS_EVENTS,
  [EVENT_TYPES.ORDER_CANCELLED]: TOPICS.ORDERS_EVENTS,
  [EVENT_TYPES.PAYMENT_SUCCEEDED]: TOPICS.PAYMENTS_EVENTS,
  [EVENT_TYPES.PAYMENT_FAILED]: TOPICS.PAYMENTS_EVENTS,
};

const EVENT_SCHEMAS = {
  [EVENT_TYPES.INVENTORY_RESERVED]: {
    version: 1,
    topic: TOPICS.INVENTORY_EVENTS,
    aggregate_type: 'inventory',
    partition_key_rule: '<store_id>:<product_id>',
    required_payload: ['reservation_id', 'store_id', 'product_id', 'user_id', 'qty', 'available_stock', 'reserved_stock', 'expires_at'],
  },
  [EVENT_TYPES.INVENTORY_RESERVATION_EXPIRED]: {
    version: 1,
    topic: TOPICS.INVENTORY_EVENTS,
    aggregate_type: 'inventory',
    partition_key_rule: '<store_id>:<product_id>',
    required_payload: ['reservation_id', 'store_id', 'product_id', 'user_id', 'qty', 'expired_at'],
  },
  [EVENT_TYPES.INVENTORY_CONFIRMED]: {
    version: 1,
    topic: TOPICS.INVENTORY_EVENTS,
    aggregate_type: 'inventory',
    partition_key_rule: '<store_id>:<product_id>',
    required_payload: ['reservation_id', 'order_id', 'store_id', 'product_id', 'qty', 'available_stock', 'reserved_stock', 'sold_stock'],
  },
  [EVENT_TYPES.INVENTORY_RELEASED]: {
    version: 1,
    topic: TOPICS.INVENTORY_EVENTS,
    aggregate_type: 'inventory',
    partition_key_rule: '<store_id>:<product_id>',
    required_payload: ['reservation_id', 'store_id', 'product_id', 'qty', 'reason', 'available_stock', 'reserved_stock'],
  },
  [EVENT_TYPES.ORDER_CREATED]: {
    version: 1,
    topic: TOPICS.ORDERS_EVENTS,
    aggregate_type: 'order',
    partition_key_rule: '<order_id>',
    required_payload: ['order_id', 'user_id', 'reservation_id', 'store_id', 'product_id', 'qty', 'amount', 'currency', 'status'],
  },
  [EVENT_TYPES.PAYMENT_REQUESTED]: {
    version: 1,
    topic: TOPICS.ORDERS_EVENTS,
    aggregate_type: 'order',
    partition_key_rule: '<order_id>',
    required_payload: ['order_id', 'user_id', 'reservation_id', 'amount', 'currency', 'idempotency_key'],
  },
  [EVENT_TYPES.PAYMENT_SUCCEEDED]: {
    version: 1,
    topic: TOPICS.PAYMENTS_EVENTS,
    aggregate_type: 'payment',
    partition_key_rule: '<order_id>',
    required_payload: ['payment_id', 'order_id', 'reservation_id', 'amount', 'currency', 'provider_ref'],
  },
  [EVENT_TYPES.PAYMENT_FAILED]: {
    version: 1,
    topic: TOPICS.PAYMENTS_EVENTS,
    aggregate_type: 'payment',
    partition_key_rule: '<order_id>',
    required_payload: ['payment_id', 'order_id', 'reservation_id', 'amount', 'currency', 'reason'],
  },
  [EVENT_TYPES.ORDER_CONFIRMED]: {
    version: 1,
    topic: TOPICS.ORDERS_EVENTS,
    aggregate_type: 'order',
    partition_key_rule: '<order_id>',
    required_payload: ['order_id', 'user_id', 'reservation_id', 'store_id', 'product_id', 'qty', 'payment_id', 'status'],
  },
  [EVENT_TYPES.ORDER_CANCELLED]: {
    version: 1,
    topic: TOPICS.ORDERS_EVENTS,
    aggregate_type: 'order',
    partition_key_rule: '<order_id>',
    required_payload: ['order_id', 'user_id', 'reservation_id', 'store_id', 'product_id', 'qty', 'reason', 'status'],
  },
};

function buildEventEnvelope({
  eventType,
  aggregateType,
  aggregateId,
  partitionKey,
  payload,
  correlationId,
  causationId,
  version = 1,
  eventId,
}) {
  const schema = EVENT_SCHEMAS[eventType];
  if (!schema) {
    throw new Error(`Unknown event type: ${eventType}`);
  }
  const missing = schema.required_payload.filter((field) => payload[field] === undefined);
  if (missing.length > 0) {
    throw new Error(`Event ${eventType} missing required payload fields: ${missing.join(', ')}`);
  }

  return {
    event_id: eventId || uuidv4(),
    event_type: eventType,
    version,
    occurred_at: new Date().toISOString(),
    aggregate_type: aggregateType || schema.aggregate_type,
    aggregate_id: String(aggregateId),
    partition_key: String(partitionKey || aggregateId),
    correlation_id: correlationId || getCorrelationId() || uuidv4(),
    causation_id: causationId || null,
    payload,
  };
}

function validateEventEnvelope(event) {
  const required = ['event_id', 'event_type', 'version', 'occurred_at', 'aggregate_type', 'aggregate_id', 'payload'];
  const missing = required.filter((field) => event[field] === undefined || event[field] === null);
  if (missing.length > 0) {
    return { valid: false, reason: `Missing envelope fields: ${missing.join(', ')}` };
  }
  const schema = EVENT_SCHEMAS[event.event_type];
  if (!schema) {
    return { valid: false, reason: `Unknown event type: ${event.event_type}` };
  }
  const missingPayload = schema.required_payload.filter((f) => event.payload[f] === undefined);
  if (missingPayload.length > 0) {
    return { valid: false, reason: `Missing payload fields: ${missingPayload.join(', ')}` };
  }
  return { valid: true };
}

module.exports = {
  TOPICS,
  EVENT_TYPES,
  EVENT_TOPICS,
  EVENT_SCHEMAS,
  buildEventEnvelope,
  validateEventEnvelope,
};
