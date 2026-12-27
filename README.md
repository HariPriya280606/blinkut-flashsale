# Blinkut Flash Sale — Zero-Oversell Inventory Management System

Production-style distributed system designed to eliminate overselling, checkout crashes, stale stock display, duplicate charges, and uncompensated payment failures during high-concurrency festival flash sales across **500 dark stores** and **50,000 units across 20 SKUs**.

---

## 1. Problem Statement

Blinkut operates 500 dark stores. At 8 PM during a festival flash sale, 50,000 units across 20 popular products go live simultaneously. Thousands of concurrent customers contend for the same store-product SKU.

The legacy system suffered from:
- **Overselling** under read-modify-write race conditions.
- **Checkout crashes** under sudden traffic spikes.
- **Incorrect stock** displayed in the client UI.
- **Duplicate orders & double charges** on network retries.
- **Payment failures without compensation** leaving stock stranded.
- **Delayed / inconsistent inventory updates** between checkout and catalog.

---

## 2. Proposed Solution

A microservice architecture built on **Node.js + Express**, **PostgreSQL** (isolated schemas per service), **Redis**, **Redpanda (Kafka API)**, **React + Vite**, **Prometheus + Grafana**, **Swagger/OpenAPI**, **k6**, and an **AI Ops Assistant + MCP Server**:

- **Zero-Oversell Guarantee**: Single-statement atomic conditional `UPDATE` inside PostgreSQL transactions backed by `CHECK (available_stock >= 0)` constraints and `FOR UPDATE` row locks on reservations.
- **Event-Driven Reliability**: Transactional Outbox Pattern (`FOR UPDATE SKIP LOCKED`) publishes domain events to Redpanda partitioned by `<store_id>:<product_id>`, consumed idempotently with DLQ & replay support.
- **Checkout Saga + Idempotency**: Orchestrated Saga with `Idempotency-Key` deduplication, HMAC-SHA256 verified payment webhooks, automatic reservation release on failure, and atomic late-capture/refund handling for delayed payments.
- **Spike Protection**: API Gateway rate limiting (Redis Lua sliding window), flash-sale waiting room (admission permits + queue position), in-flight backpressure (`429` + `Retry-After`), and CQRS catalog read models cached in Redis with stale-cache fallback.

---

## 3. Architecture Diagram

```mermaid
flowchart LR
  Client["React + Vite Frontend / k6"] --> GW["API Gateway (:3000)<br/>JWT · Rate Limit · Waiting Room · Backpressure · HMAC Verify"]

  GW -->|"GET /products"| Cat["Catalog Service (:3001)<br/>CQRS Read Model + Stale Cache"]
  GW -->|"POST /cart/reserve"| Inv["Inventory Service (:3002)<br/>Atomic Conditional UPDATE · TTL Worker"]
  GW -->|"POST /checkout · GET /orders/:id"| Chk["Checkout Service (:3003)<br/>Saga Orchestrator · Idempotency"]
  GW -->|"POST /payments/webhook"| Pay["Payment Service (:3004)<br/>Mock Provider · HMAC-SHA256 Signer"]
  GW -->|"POST /aiops/ask"| AIOps["AI Ops & MCP Server (:3006)<br/>Live PromQL + JSONL Logs"]

  Chk -->|"charge / refund"| Pay
  Chk -->|"confirm / release"| Inv
  Pay -->|"signed X-Signature webhook"| GW

  Inv --> PG[("PostgreSQL 16<br/>Isolated Schemas")]
  Cat --> PG
  Chk --> PG
  Pay --> PG
  Notif["Notification Worker (:3005)"] --> PG

  Cat --> Redis[("Redis 7<br/>Cache · Rate Limit · Waiting Room")]
  GW --> Redis

  Inv -.->|"Outbox"| Kafka[("Redpanda / Kafka<br/>inventory · orders · payments · DLQs")]
  Chk -.->|"Outbox"| Kafka
  Pay -.->|"Outbox"| Kafka

  Kafka --> Cat
  Kafka --> Chk
  Kafka --> Notif

  Prom["Prometheus (:9090)"] --> Graf["Grafana (:3007)"]
  AIOps --> Prom
```

---

## 4. Service Responsibilities

| Service | Port | Responsibility |
|---|---|---|
| **API Gateway** (`services/api-gateway`) | `3000` | JWT auth, Redis sliding-window rate limit, flash-sale waiting room, backpressure (`429` + `Retry-After`), raw-body HMAC-SHA256 webhook verification, Swagger UI (`/api/docs`), eval hook (`POST /api/eval/setup`). |
| **Catalog Service** (`services/catalog-service`) | `3001` | Store & product catalog, CQRS read model (`catalog.store_product_read_model`), Redis fresh + stale cache, idempotent Kafka projector updating stock asynchronously. |
| **Inventory Service** (`services/inventory-service`) | `3002` | Source of truth for stock, atomic `reserve`, idempotent `confirm`/`release`, late-payment capture protection, TTL expiration worker (`FOR UPDATE SKIP LOCKED`), transactional outbox, oversell audit. |
| **Checkout Service** (`services/checkout-service`) | `3003` | Order creation, `Idempotency-Key` enforcement, orchestrated Checkout Saga, compensation on payment failure/expiry, Kafka backup consumer for payment events, transactional outbox. |
| **Payment Service** (`services/payment-service`) | `3004` | Mock payment provider with configurable delay/failure simulation, duplicate charge prevention (`UNIQUE order_id`), HMAC-SHA256 signed webhook delivery with retries, refund compensation. |
| **Notification Worker** (`services/notification-worker`) | `3005` | Idempotent Kafka consumer for `orders.events`, persists user notifications (`OrderCreated`, `OrderConfirmed`, `OrderCancelled`), DLQ routing. |
| **AI Ops & MCP Server** (`services/ai-ops`) | `3006` / stdio | Real MCP server (JSON-RPC 2.0) & HTTP assistant that queries live Prometheus RED metrics, structured JSONL service logs, outbox status, and PostgreSQL zero-oversell audit. |
| **Frontend** (`frontend`) | `8080` (Docker) / `5173` (Vite) | Store picker, 8 PM countdown, catalog stock badges + cache source, reservation TTL timer, idempotent checkout, payment simulator mode, order tracking, notifications, AI Ops panel. |

---

## 5. Database Schema

All services share a single PostgreSQL 16 instance in Docker Compose for lightweight local deployment while maintaining strict **schema-level ownership boundaries** (`db/migrations/001_init.sql`):

- `catalog`: `stores`, `products`, `store_product_read_model` (CQRS), `processed_events`
- `inventory`: `inventory_items` (`CHECK >= 0` on `available_stock`, `reserved_stock`, `sold_stock`), `reservations`, `outbox_events`, `processed_events`
- `checkout`: `orders` (`UNIQUE reservation_id`), `saga_state`, `idempotency_keys`, `outbox_events`, `processed_events`
- `payment`: `payments` (`UNIQUE order_id`, `UNIQUE idempotency_key`), `webhook_deliveries`, `processed_webhooks`, `outbox_events`, `processed_events`
- `notifications`: `notifications`, `processed_events`

Seed script (`db/seed.js`) seeds **500 dark stores**, **20 flash-sale products**, and **50,000 exact total units** (10,000 store-product rows × 5 units each).

---

## 6. API Documentation

Interactive Swagger UI is served at: **`http://localhost:3000/api/docs`**  
Raw OpenAPI 3.0 specification: [docs/openapi.yaml](docs/openapi.yaml)

### Mandatory API Contracts

| Method | Path | Auth | Notes |
|---|---|---|---|
| `GET` | `/api/stores/:storeId/products` | Public | Returns CQRS read model cached in Redis (never blocks on Inventory Service). |
| `POST` | `/api/cart/reserve` | Bearer JWT | Body `{ store_id, product_id, qty }`. Returns `{ reservation_id }` (`201`), `409` when sold out, `429` + `Retry-After` when shedding load. |
| `POST` | `/api/checkout` | Bearer JWT + `Idempotency-Key` | Body `{ reservation_id }`. Returns `{ id, status, ... }`. Returns `400` if `Idempotency-Key` missing. |
| `POST` | `/api/payments/webhook` | `X-Signature` HMAC-SHA256 | Header `X-Signature: t=<unix>,v1=<hex>`. Signed payload `<t>.<raw request body>`. Secret `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`. |
| `GET` | `/api/orders/:id` | Bearer JWT | Returns order details; `status` is `CONFIRMED` once payment succeeds and inventory is confirmed. |
| `POST` | `/api/eval/setup` | Flag `ENABLE_EVAL_ENDPOINTS=true` | Body `{ store_id, product_id, stock, users }`. Returns `{ users: [{ id, token }] }`. Returns `404` when flag is disabled. |

---

## 7. Event Schemas

Full canonical envelope, partition keys, topic mapping, DLQ strategy, and all 10 JSON schemas are documented in **[docs/events.md](docs/events.md)** and enforced in code by [shared/src/events.js](shared/src/events.js):

`InventoryReserved`, `InventoryReservationExpired`, `InventoryConfirmed`, `InventoryReleased`, `OrderCreated`, `PaymentRequested`, `PaymentSucceeded`, `PaymentFailed`, `OrderConfirmed`, `OrderCancelled`.

---

## 8. Reservation Lifecycle

```text
  [Available Stock]
         │
         │ POST /api/cart/reserve (atomic conditional UPDATE)
         ▼
      ACTIVE  ─── TTL expires (FOR UPDATE SKIP LOCKED) ───► EXPIRED ──► stock restored
         │                                                     │
         ├── Payment failed / cancel ──► RELEASED ──► stock restored
         │                                                     │
         │                                       (late webhook race!)
         │                                       atomic re-acquire from available_stock
         │                                                     ▼
         └── PaymentSucceeded ────────► CONFIRMED      CONFIRMED_LATE (or 409 → Refund)
```

---

## 9. Checkout Saga Explanation

Blinkut uses an **orchestrated Saga** persisted in `checkout.saga_state`:

1. **Idempotency Claim**: Atomically inserts `(user_id, Idempotency-Key)` with SHA-256 request hash into `checkout.idempotency_keys`.
2. **Validate Reservation**: Verifies ownership and `ACTIVE` state in Inventory Service.
3. **Create Order (`PAYMENT_PENDING`)**: Persists order, saga state, `OrderCreated`, and `PaymentRequested` outbox events in **one transaction**.
4. **Charge Payment**: Calls Payment Service with idempotency key `charge:<order_id>`.
5. **Handle Outcome (Webhook OR Kafka fallback — both idempotent)**:
   - **PaymentSucceeded**: Calls Inventory `confirm` → order becomes `CONFIRMED` + `OrderConfirmed` outbox event. If reservation had already expired and stock is exhausted, triggers **Payment Refund** and cancels the order (`COMPENSATED`).
   - **PaymentFailed / Timeout**: Calls Inventory `release` → order becomes `CANCELLED` + `OrderCancelled` outbox event.

---

## 10. Transactional Outbox Pattern

No service ever executes a DB write and a Kafka publish as two independent calls.

1. Business state mutation and `INSERT INTO <schema>.outbox_events` execute inside the **same PostgreSQL transaction**.
2. A background Outbox Publisher polls `WHERE status = 'PENDING' ORDER BY id ASC LIMIT $1 FOR UPDATE SKIP LOCKED`, allowing safe horizontal scaling.
3. Messages are published to Redpanda with `key = partition_key` (`<store_id>:<product_id>` for inventory events) to guarantee strict per-SKU ordering.
4. Failed publishes back off exponentially and mark `FAILED` after `OUTBOX_MAX_RETRIES`.
5. Replay is supported via `POST /internal/outbox/replay` (`{ from_id, event_type, status }`).

---

## 11. Idempotency Strategy

| Layer | Mechanism |
|---|---|
| Cart Reservation | Optional `Idempotency-Key` with `UNIQUE (user_id, idempotency_key)` on `inventory.reservations`. |
| Checkout | Mandatory `Idempotency-Key` stored in `checkout.idempotency_keys` with SHA-256 request payload hash (`422` on mismatched reuse) and `UNIQUE (reservation_id)` on `checkout.orders`. |
| Payment Charge | `UNIQUE (order_id)` and `UNIQUE (idempotency_key)` on `payment.payments`. |
| Webhook Verification | `payment.processed_webhooks` deduplication table + idempotent state machine in Checkout. |
| Inventory Confirm / Release | `FOR UPDATE` row lock checks terminal states (`CONFIRMED`, `CONFIRMED_LATE`, `RELEASED`, `EXPIRED`) and returns cleanly on duplicate calls. |
| Kafka Consumers | `INSERT INTO processed_events ... ON CONFLICT DO NOTHING` inside the same DB transaction as the projection/handler. |

---

## 12. Concurrency Handling

The core zero-oversell write is a single PostgreSQL atomic conditional update:

```sql
UPDATE inventory.inventory_items
SET available_stock = available_stock - $3,
    reserved_stock  = reserved_stock + $3,
    version         = version + 1,
    updated_at      = NOW()
WHERE store_id = $1
  AND product_id = $2
  AND available_stock >= $3
RETURNING store_id, product_id, available_stock, reserved_stock, sold_stock, version;
```

- PostgreSQL acquires an exclusive row-level lock on `(store_id, product_id)` for the duration of the transaction.
- `100` concurrent buyers competing for `10` units serialize cleanly on that row lock; **exactly 10** satisfy `available_stock >= 1` and succeed (`201`), while **90** get `rowCount = 0` and receive `409 SOLD_OUT`.
- Database `CHECK (available_stock >= 0 AND reserved_stock >= 0 AND sold_stock >= 0)` acts as a hard safety net even against application bugs.

---

## 13. How to Run Locally (Docker Compose)

```bash
cp .env.example .env
docker compose up --build -d
```

Services available once healthy:
- **Frontend UI**: http://localhost:8080
- **API Gateway**: http://localhost:3000
- **Swagger / OpenAPI Docs**: http://localhost:3000/api/docs
- **Prometheus**: http://localhost:9090
- **Grafana**: http://localhost:3007 (user: `admin`, pass: `blinkut_admin`)
- **AI Ops HTTP API**: http://localhost:3006

### Using the AI Ops MCP Server

Configure your MCP client (stdio transport):
```json
{
  "mcpServers": {
    "blinkut-ai-ops": {
      "command": "node",
      "args": ["services/ai-ops/src/mcp-server.js"],
      "env": {
        "PROMETHEUS_URL": "http://localhost:9090",
        "LOG_FILE_DIR": "/var/log/blinkut",
        "API_GATEWAY_URL": "http://localhost:3000",
        "INVENTORY_SERVICE_URL": "http://localhost:3002"
      }
    }
  }
}
```

---

## 14. How to Run Tests

```bash
npm install
npm run test:unit          # Unit tests (HMAC-SHA256, 10 event schemas, JWT, backpressure, AI Ops logs)
npm run test:concurrency   # 100 concurrent buyers vs stock=10 against live PostgreSQL
npm run test:integration   # End-to-end API contract & eval verification against running API Gateway
npm run test:all           # Runs all suites
```

---

## 15. How to Run Load Tests (k6)

Run against the live Docker Compose stack (writes real measured metrics to `load-tests/results/summary.json`):

```powershell
# PowerShell (uses local k6 if installed, otherwise grafana/k6 Docker image)
./load-tests/run-load-test.ps1 -BaseUrl http://localhost:3000 -TargetRps 3000 -InitialStock 100 -Duration 20s
```

Or directly:
```bash
k6 run -e BASE_URL=http://localhost:3000 -e TARGET_RPS=3000 -e INITIAL_STOCK=100 load-tests/flash-sale.js
```

> **Honesty Note**: This repository does not include fabricated load-test numbers. Run the script against your live deployment to generate `load-tests/results/summary.json` with real measured RPS, average latency, p95 latency, error rate, successful reservations, and oversell count (must be `0`).

---

## 16. Deployment Instructions

For production deployments:
1. Set `ENABLE_EVAL_ENDPOINTS=false` (disables `POST /api/eval/setup` with `404`).
2. Rotate `JWT_SECRET`, `INTERNAL_API_KEY`, `PAYMENT_WEBHOOK_SECRET`, and `PGPASSWORD` via a secret manager.
3. Run PostgreSQL in HA mode with primary/replica + PgBouncer transaction pooling.
4. Run Redpanda/Kafka with replication factor `3` and `min.insync.replicas=2`.
5. Scale stateless services (`api-gateway`, `catalog-service`, `checkout-service`, `inventory-service`) horizontally behind a load balancer.

---

## 17. Known Limitations & Future Improvements

- Single-instance PostgreSQL & Redpanda in local `docker-compose.yml` (production requires clustered HA & connection pooling).
- Mock payment provider simulates delay/decline; real deployment should integrate Stripe/Razorpay SDKs with reconciliation cron jobs.
- Single-item reservation per `POST /api/cart/reserve` call matches the evaluation contract; multi-item carts would sort `(store_id, product_id)` before locking to prevent deadlocks.
- Shared JSONL log volume feeds the AI Ops assistant locally; production should back the same MCP tools with Grafana Loki or OpenSearch.
- AI Ops natural language synthesis uses grounded deterministic analysis by default and upgrades to LLM synthesis when `OPENAI_API_KEY` is provided.

---

## Architecture Interview Questions & Answers

### 1. What consistency model does the system use?
**Hybrid model**:
- **Strong consistency (ACID serializable row-level updates)** on the **write path** inside PostgreSQL (`inventory.inventory_items`, `inventory.reservations`, `checkout.orders`, `payment.payments`). A reservation decision never reads Redis cache.
- **Eventual consistency** on the **read path** (Catalog CQRS read model & Redis cache), **async projections** (notifications), and **cross-service Saga completion** (via outbox + Kafka + webhooks).

### 2. How does it prevent overselling?
Three defense-in-depth layers:
1. **Atomic conditional `UPDATE ... WHERE available_stock >= $qty`** inside a PostgreSQL transaction — impossible for two concurrent buyers to claim the same unit.
2. **Database `CHECK` constraints** (`available_stock >= 0`, `reserved_stock >= 0`, `sold_stock >= 0`) reject invalid writes even if application code has a bug.
3. **Never trusting cache for reservation decisions**: Redis only serves Catalog browsing; `POST /api/cart/reserve` always commits against authoritative PostgreSQL rows.

### 3. What was the hardest race condition?
**Reservation Expiration vs. Late Payment Confirmation**:
A user reserves stock, pays at `t = 4m59s`, and the payment webhook arrives at `t = 5m02s` — right after the TTL expiration worker released the reservation back to `available_stock`.
- Both the Expiration Worker and `confirmReservation()` lock the reservation row with `SELECT ... FOR UPDATE`, preventing double state transitions.
- If the worker wins first and marks the reservation `EXPIRED`, `confirmReservation()` attempts an **atomic late-capture** directly from `available_stock >= qty` (`CONFIRMED_LATE`).
- Only if the stock is genuinely sold out does it return `409 RESERVATION_EXPIRED_SOLD_OUT`, triggering Checkout Saga compensation to **refund** the payment and cancel the order.

### 4. Why was Redpanda (Kafka API) selected?
- **Strict per-key ordering**: Partitioning `inventory.events` by `<store_id>:<product_id>` guarantees sequential event projection into the CQRS read model without blocking unrelated stores/SKUs.
- **Durable replay & offset management**: Consumers can replay history for rebuilding read models or recovering from bugs.
- **Operational simplicity**: Redpanda is wire-compatible with Kafka (`kafkajs`) as a single lightweight binary without ZooKeeper overhead.

### 5. What happens when a payment succeeds but the webhook is delayed?
1. The order stays `PAYMENT_PENDING`.
2. When the webhook eventually arrives (even minutes later), signature verification checks HMAC-SHA256 (`X-Signature`).
3. Meanwhile, Payment Service also wrote `PaymentSucceeded` into its transactional outbox and published it to Kafka (`payments.events`) — Checkout's Kafka consumer executes the exact same idempotent `handlePaymentOutcome()`.
4. Whichever arrives first confirms inventory (using normal `CONFIRMED` or atomic late-capture `CONFIRMED_LATE`) or triggers a refund if expired and sold out. The duplicate arrival is a clean no-op.

### 6. What happens when a Kafka consumer crashes?
- Every consumer executes `INSERT INTO processed_events ... ON CONFLICT DO NOTHING` and its state update inside **one PostgreSQL transaction**, committing the Kafka offset only after the handler finishes.
- On crash before commit, the transaction rolls back and Redpanda redelivers the message to another instance in the consumer group.
- On crash *after* DB commit but before offset commit, redelivery hits `processed_events` and is safely skipped (effectively-once processing).
- Poison messages exhausting retries route to a Dead Letter Queue (`dlq.*`) so they never block partition progress.

### 7. What breaks first at 10x traffic?
1. **Hot-row lock contention in PostgreSQL**: Thousands of concurrent `UPDATE` statements targeting the exact same `(store_id, product_id)` serialize on a single row lock, exhausting DB connections and spiking p99 latency.
   - *Mitigation*: PgBouncer transaction pooling, Redis pre-admission token buckets / waiting room, and **inventory sharding** (split 1 hot SKU row into `N` bucket rows e.g. `bucket_id = hash(user) % 16`).
2. **Connection pool saturation & synchronous HTTP fan-out** between Gateway, Checkout, Payment, and Inventory.
   - *Mitigation*: Asynchronous command queues, aggressive timeouts + circuit breakers, and horizontal gateway load shedding (`429`).
3. **Outbox polling table bloat** under heavy write throughput.
   - *Mitigation*: Periodic archival/partitioning of `PUBLISHED` rows, or upgrading from polling to **Debezium CDC** reading PostgreSQL WAL.
