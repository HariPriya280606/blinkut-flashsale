# Blinkut Flash Sale — Event Schema Registry

All domain events are written atomically to the producing service's **Transactional Outbox** table within the same PostgreSQL transaction as the state change, then published to **Redpanda (Kafka API)** by a background worker using `FOR UPDATE SKIP LOCKED`.

## Common Event Envelope

Every message on Kafka follows this canonical envelope:

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "InventoryReserved",
  "version": 1,
  "occurred_at": "2026-12-27T14:30:00.123Z",
  "aggregate_type": "inventory",
  "aggregate_id": "store_1:product_1",
  "partition_key": "store_1:product_1",
  "correlation_id": "c7a1f3d2-...",
  "causation_id": null,
  "payload": {}
}
```

| Field | Type | Description |
|---|---|---|
| `event_id` | UUID v4 | Globally unique identifier used by consumers for idempotency (`processed_events`). |
| `event_type` | string | Domain event name. |
| `version` | integer | Schema version (starts at `1`). |
| `occurred_at` | ISO-8601 UTC | Event creation timestamp inside the producer transaction. |
| `aggregate_type` | string | `inventory`, `order`, or `payment`. |
| `aggregate_id` | string | Identifier of the owning aggregate. |
| `partition_key` | string | Kafka message key guaranteeing strict ordering (`<store_id>:<product_id>` for inventory; `<order_id>` for order/payment). |
| `correlation_id` | string | Distributed tracing ID propagated across services and logs. |
| `causation_id` | string \| null | Optional parent event ID. |
| `payload` | object | Event-specific body documented below. |

---

## Topic Mapping

| Topic | Partitions | Partition Key | Events |
|---|---|---|---|
| `inventory.events` | 6 | `<store_id>:<product_id>` | `InventoryReserved`, `InventoryReservationExpired`, `InventoryConfirmed`, `InventoryReleased` |
| `orders.events` | 6 | `<order_id>` | `OrderCreated`, `PaymentRequested`, `OrderConfirmed`, `OrderCancelled` |
| `payments.events` | 6 | `<order_id>` | `PaymentSucceeded`, `PaymentFailed` |
| `dlq.catalog` | 1 | `event_id` | Poison messages from Catalog projector |
| `dlq.checkout` | 1 | `event_id` | Poison messages from Checkout Saga consumer |
| `dlq.notifications` | 1 | `event_id` | Poison messages from Notification Worker |

---

## Inventory Events (`inventory.events`)

### 1. `InventoryReserved` (v1)
Produced when stock is atomically decremented from `available_stock` to `reserved_stock`.
```json
{
  "reservation_id": "res_...",
  "store_id": "store_1",
  "product_id": "product_1",
  "user_id": "user_1",
  "qty": 2,
  "available_stock": 8,
  "reserved_stock": 2,
  "sold_stock": 0,
  "stock_version": 2,
  "expires_at": "2026-12-27T14:35:00.000Z"
}
```

### 2. `InventoryReservationExpired` (v1)
Produced by the TTL expiration worker when an `ACTIVE` reservation passes `expires_at`.
```json
{
  "reservation_id": "res_...",
  "store_id": "store_1",
  "product_id": "product_1",
  "user_id": "user_1",
  "qty": 2,
  "expired_at": "2026-12-27T14:35:01.000Z"
}
```

### 3. `InventoryConfirmed` (v1)
Produced when reserved stock transitions to `sold_stock` (or atomically captured late after expiration).
```json
{
  "reservation_id": "res_...",
  "order_id": "order_...",
  "store_id": "store_1",
  "product_id": "product_1",
  "qty": 2,
  "available_stock": 8,
  "reserved_stock": 0,
  "sold_stock": 2,
  "stock_version": 3,
  "late_capture": false
}
```

### 4. `InventoryReleased` (v1)
Produced when held stock returns to `available_stock` (payment failure, cancellation, or TTL expiration).
```json
{
  "reservation_id": "res_...",
  "store_id": "store_1",
  "product_id": "product_1",
  "qty": 2,
  "reason": "PAYMENT_FAILED",
  "available_stock": 10,
  "reserved_stock": 0,
  "sold_stock": 0,
  "stock_version": 3
}
```

---

## Order Events (`orders.events`)

### 5. `OrderCreated` (v1)
```json
{
  "order_id": "order_...",
  "user_id": "user_1",
  "reservation_id": "res_...",
  "store_id": "store_1",
  "product_id": "product_1",
  "qty": 2,
  "amount": 159800,
  "currency": "INR",
  "status": "PAYMENT_PENDING"
}
```

### 6. `PaymentRequested` (v1)
```json
{
  "order_id": "order_...",
  "user_id": "user_1",
  "reservation_id": "res_...",
  "amount": 159800,
  "currency": "INR",
  "idempotency_key": "charge:order_..."
}
```

### 7. `OrderConfirmed` (v1)
```json
{
  "order_id": "order_...",
  "user_id": "user_1",
  "reservation_id": "res_...",
  "store_id": "store_1",
  "product_id": "product_1",
  "qty": 2,
  "payment_id": "pay_...",
  "status": "CONFIRMED",
  "late_capture": false
}
```

### 8. `OrderCancelled` (v1)
```json
{
  "order_id": "order_...",
  "user_id": "user_1",
  "reservation_id": "res_...",
  "store_id": "store_1",
  "product_id": "product_1",
  "qty": 2,
  "reason": "MOCK_PROVIDER_DECLINED",
  "status": "CANCELLED"
}
```

---

## Payment Events (`payments.events`)

### 9. `PaymentSucceeded` (v1)
```json
{
  "payment_id": "pay_...",
  "order_id": "order_...",
  "reservation_id": "res_...",
  "amount": 159800,
  "currency": "INR",
  "provider_ref": "mock_prov_a1b2c3d4e5f6"
}
```

### 10. `PaymentFailed` (v1)
```json
{
  "payment_id": "pay_...",
  "order_id": "order_...",
  "reservation_id": "res_...",
  "amount": 159800,
  "currency": "INR",
  "reason": "MOCK_PROVIDER_DECLINED"
}
```

---

## Event Replay & DLQ Recovery

- **Outbox Replay**: `POST /internal/outbox/replay` on Inventory, Checkout, or Payment Service resets selected rows (`from_id`, `event_type`, `status`) back to `PENDING` so the background publisher re-emits them. Because every consumer records `event_id` in its `processed_events` table and checks monotonic `stock_version` where applicable, replay is safe and idempotent.
- **Dead Letter Queues**: Messages that fail JSON parsing, schema validation, or exhaust `maxRetries` (default `3`) are routed to `dlq.catalog`, `dlq.checkout`, or `dlq.notifications` with full error metadata and the original event payload.
