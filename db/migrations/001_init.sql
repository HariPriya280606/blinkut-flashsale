-- =============================================================================
-- Blinkut Flash Sale - Zero-Oversell Inventory Management System
-- Migration 001: Initial Schema across Isolated Service Boundaries
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- Logical service isolation via dedicated PostgreSQL schemas
CREATE SCHEMA IF NOT EXISTS catalog;
CREATE SCHEMA IF NOT EXISTS inventory;
CREATE SCHEMA IF NOT EXISTS checkout;
CREATE SCHEMA IF NOT EXISTS payment;
CREATE SCHEMA IF NOT EXISTS notifications;

-- =============================================================================
-- 1. CATALOG SERVICE SCHEMA (with CQRS read model)
-- =============================================================================

CREATE TABLE IF NOT EXISTS catalog.stores (
  id           TEXT PRIMARY KEY,
  name         TEXT NOT NULL,
  city         TEXT NOT NULL,
  zone         TEXT NOT NULL,
  is_active    BOOLEAN NOT NULL DEFAULT TRUE,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS catalog.products (
  id             TEXT PRIMARY KEY,
  sku            TEXT UNIQUE NOT NULL,
  name           TEXT NOT NULL,
  description    TEXT NOT NULL DEFAULT '',
  category       TEXT NOT NULL,
  price_cents    INTEGER NOT NULL CHECK (price_cents >= 0),
  currency       TEXT NOT NULL DEFAULT 'INR',
  image_url      TEXT NOT NULL DEFAULT '',
  is_flash_sale  BOOLEAN NOT NULL DEFAULT TRUE,
  flash_sale_at  TIMESTAMPTZ,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- CQRS Read Model projected asynchronously from Inventory Service Kafka events
CREATE TABLE IF NOT EXISTS catalog.store_product_read_model (
  store_id         TEXT NOT NULL REFERENCES catalog.stores(id) ON DELETE CASCADE,
  product_id       TEXT NOT NULL REFERENCES catalog.products(id) ON DELETE CASCADE,
  available_stock  INTEGER NOT NULL DEFAULT 0 CHECK (available_stock >= 0),
  reserved_stock   INTEGER NOT NULL DEFAULT 0 CHECK (reserved_stock >= 0),
  sold_stock       INTEGER NOT NULL DEFAULT 0 CHECK (sold_stock >= 0),
  last_event_id    TEXT,
  stock_version    BIGINT NOT NULL DEFAULT 0,
  stock_as_of      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (store_id, product_id)
);

CREATE INDEX IF NOT EXISTS idx_read_model_store ON catalog.store_product_read_model(store_id);

CREATE TABLE IF NOT EXISTS catalog.processed_events (
  event_id        TEXT NOT NULL,
  consumer_group  TEXT NOT NULL,
  event_type      TEXT NOT NULL,
  processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (event_id, consumer_group)
);

-- =============================================================================
-- 2. INVENTORY SERVICE SCHEMA (Source of Truth — Zero-Oversell Core)
-- =============================================================================

CREATE TABLE IF NOT EXISTS inventory.inventory_items (
  store_id         TEXT NOT NULL,
  product_id       TEXT NOT NULL,
  initial_stock    INTEGER NOT NULL DEFAULT 0 CHECK (initial_stock >= 0),
  available_stock  INTEGER NOT NULL CHECK (available_stock >= 0),
  reserved_stock   INTEGER NOT NULL CHECK (reserved_stock >= 0),
  sold_stock       INTEGER NOT NULL CHECK (sold_stock >= 0),
  version          BIGINT NOT NULL DEFAULT 1,
  updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (store_id, product_id)
);

CREATE INDEX IF NOT EXISTS idx_inventory_items_product ON inventory.inventory_items(product_id);

CREATE TABLE IF NOT EXISTS inventory.reservations (
  id                TEXT PRIMARY KEY,
  store_id          TEXT NOT NULL,
  product_id        TEXT NOT NULL,
  user_id           TEXT NOT NULL,
  qty               INTEGER NOT NULL CHECK (qty > 0),
  status            TEXT NOT NULL CHECK (status IN ('ACTIVE', 'CONFIRMED', 'CONFIRMED_LATE', 'RELEASED', 'EXPIRED')),
  idempotency_key   TEXT,
  order_id          TEXT,
  release_reason    TEXT,
  expires_at        TIMESTAMPTZ NOT NULL,
  confirmed_at      TIMESTAMPTZ,
  released_at       TIMESTAMPTZ,
  expired_at        TIMESTAMPTZ,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  FOREIGN KEY (store_id, product_id) REFERENCES inventory.inventory_items(store_id, product_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_reservations_user_idem
  ON inventory.reservations(user_id, idempotency_key)
  WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_reservations_active_expiry
  ON inventory.reservations(expires_at)
  WHERE status = 'ACTIVE';

CREATE INDEX IF NOT EXISTS idx_reservations_store_product
  ON inventory.reservations(store_id, product_id, status);

CREATE TABLE IF NOT EXISTS inventory.outbox_events (
  id              BIGSERIAL PRIMARY KEY,
  event_id        TEXT UNIQUE NOT NULL,
  event_type      TEXT NOT NULL,
  topic           TEXT NOT NULL,
  partition_key   TEXT NOT NULL,
  aggregate_type  TEXT NOT NULL,
  aggregate_id    TEXT NOT NULL,
  version         INTEGER NOT NULL DEFAULT 1,
  correlation_id  TEXT,
  payload         JSONB NOT NULL,
  status          TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
  retry_count     INTEGER NOT NULL DEFAULT 0,
  last_error      TEXT,
  next_retry_at   TIMESTAMPTZ,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  published_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_inventory_outbox_pending
  ON inventory.outbox_events(status, next_retry_at, id)
  WHERE status = 'PENDING';

CREATE TABLE IF NOT EXISTS inventory.processed_events (
  event_id        TEXT NOT NULL,
  consumer_group  TEXT NOT NULL,
  event_type      TEXT NOT NULL,
  processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (event_id, consumer_group)
);

-- =============================================================================
-- 3. CHECKOUT SERVICE SCHEMA (Orders + Saga State + Idempotency)
-- =============================================================================

CREATE TABLE IF NOT EXISTS checkout.orders (
  id               TEXT PRIMARY KEY,
  user_id          TEXT NOT NULL,
  reservation_id   TEXT UNIQUE NOT NULL,
  store_id         TEXT NOT NULL,
  product_id       TEXT NOT NULL,
  qty              INTEGER NOT NULL CHECK (qty > 0),
  unit_price_cents INTEGER NOT NULL DEFAULT 0 CHECK (unit_price_cents >= 0),
  amount_cents     INTEGER NOT NULL DEFAULT 0 CHECK (amount_cents >= 0),
  currency         TEXT NOT NULL DEFAULT 'INR',
  status           TEXT NOT NULL CHECK (status IN (
                     'PENDING',
                     'PAYMENT_PENDING',
                     'CONFIRMED',
                     'CANCELLED',
                     'REFUND_PENDING'
                   )),
  payment_id       TEXT,
  idempotency_key  TEXT NOT NULL,
  failure_reason   TEXT,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  confirmed_at     TIMESTAMPTZ,
  cancelled_at     TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_orders_user_created ON checkout.orders(user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_orders_status ON checkout.orders(status);
CREATE INDEX IF NOT EXISTS idx_orders_payment ON checkout.orders(payment_id) WHERE payment_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS checkout.saga_state (
  order_id        TEXT PRIMARY KEY REFERENCES checkout.orders(id) ON DELETE CASCADE,
  current_step    TEXT NOT NULL CHECK (current_step IN (
                    'RESERVATION_VALIDATED',
                    'PAYMENT_REQUESTED',
                    'PAYMENT_SUCCEEDED',
                    'PAYMENT_FAILED',
                    'INVENTORY_CONFIRMED',
                    'INVENTORY_RELEASED',
                    'REFUND_REQUESTED',
                    'COMPLETED',
                    'COMPENSATED'
                  )),
  attempts        INTEGER NOT NULL DEFAULT 0,
  last_error      TEXT,
  history         JSONB NOT NULL DEFAULT '[]'::jsonb,
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS checkout.idempotency_keys (
  user_id          TEXT NOT NULL,
  idempotency_key  TEXT NOT NULL,
  request_hash     TEXT NOT NULL,
  order_id         TEXT REFERENCES checkout.orders(id) ON DELETE SET NULL,
  response_status  INTEGER,
  response_body    JSONB,
  status           TEXT NOT NULL DEFAULT 'IN_PROGRESS' CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
  created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (user_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS checkout.outbox_events (
  id              BIGSERIAL PRIMARY KEY,
  event_id        TEXT UNIQUE NOT NULL,
  event_type      TEXT NOT NULL,
  topic           TEXT NOT NULL,
  partition_key   TEXT NOT NULL,
  aggregate_type  TEXT NOT NULL,
  aggregate_id    TEXT NOT NULL,
  version         INTEGER NOT NULL DEFAULT 1,
  correlation_id  TEXT,
  payload         JSONB NOT NULL,
  status          TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
  retry_count     INTEGER NOT NULL DEFAULT 0,
  last_error      TEXT,
  next_retry_at   TIMESTAMPTZ,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  published_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_checkout_outbox_pending
  ON checkout.outbox_events(status, next_retry_at, id)
  WHERE status = 'PENDING';

CREATE TABLE IF NOT EXISTS checkout.processed_events (
  event_id        TEXT NOT NULL,
  consumer_group  TEXT NOT NULL,
  event_type      TEXT NOT NULL,
  processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (event_id, consumer_group)
);

-- =============================================================================
-- 4. PAYMENT SERVICE SCHEMA (Charges + Webhooks + Deduplication)
-- =============================================================================

CREATE TABLE IF NOT EXISTS payment.payments (
  id               TEXT PRIMARY KEY,
  order_id         TEXT UNIQUE NOT NULL,
  user_id          TEXT NOT NULL,
  reservation_id   TEXT NOT NULL,
  amount_cents     INTEGER NOT NULL CHECK (amount_cents >= 0),
  currency         TEXT NOT NULL DEFAULT 'INR',
  idempotency_key  TEXT UNIQUE NOT NULL,
  provider_ref     TEXT,
  status           TEXT NOT NULL CHECK (status IN ('PENDING', 'SUCCEEDED', 'FAILED', 'REFUNDED')),
  failure_reason   TEXT,
  webhook_sent     BOOLEAN NOT NULL DEFAULT FALSE,
  webhook_attempts INTEGER NOT NULL DEFAULT 0,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS payment.webhook_deliveries (
  id              BIGSERIAL PRIMARY KEY,
  payment_id      TEXT REFERENCES payment.payments(id) ON DELETE CASCADE,
  event_id        TEXT NOT NULL,
  event_type      TEXT NOT NULL,
  target_url      TEXT NOT NULL,
  request_body    TEXT NOT NULL,
  signature       TEXT NOT NULL,
  http_status     INTEGER,
  response_body   TEXT,
  attempt         INTEGER NOT NULL DEFAULT 1,
  delivered       BOOLEAN NOT NULL DEFAULT FALSE,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS payment.processed_webhooks (
  webhook_key     TEXT PRIMARY KEY,
  order_id        TEXT,
  payment_id      TEXT,
  event_type      TEXT NOT NULL,
  signature       TEXT NOT NULL,
  payload         JSONB NOT NULL,
  processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS payment.outbox_events (
  id              BIGSERIAL PRIMARY KEY,
  event_id        TEXT UNIQUE NOT NULL,
  event_type      TEXT NOT NULL,
  topic           TEXT NOT NULL,
  partition_key   TEXT NOT NULL,
  aggregate_type  TEXT NOT NULL,
  aggregate_id    TEXT NOT NULL,
  version         INTEGER NOT NULL DEFAULT 1,
  correlation_id  TEXT,
  payload         JSONB NOT NULL,
  status          TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
  retry_count     INTEGER NOT NULL DEFAULT 0,
  last_error      TEXT,
  next_retry_at   TIMESTAMPTZ,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  published_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_payment_outbox_pending
  ON payment.outbox_events(status, next_retry_at, id)
  WHERE status = 'PENDING';

CREATE TABLE IF NOT EXISTS payment.processed_events (
  event_id        TEXT NOT NULL,
  consumer_group  TEXT NOT NULL,
  event_type      TEXT NOT NULL,
  processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (event_id, consumer_group)
);

-- =============================================================================
-- 5. NOTIFICATION WORKER SCHEMA
-- =============================================================================

CREATE TABLE IF NOT EXISTS notifications.notifications (
  id              BIGSERIAL PRIMARY KEY,
  event_id        TEXT UNIQUE NOT NULL,
  user_id         TEXT NOT NULL,
  order_id        TEXT,
  event_type      TEXT NOT NULL,
  channel         TEXT NOT NULL DEFAULT 'IN_APP',
  title           TEXT NOT NULL,
  message         TEXT NOT NULL,
  metadata        JSONB NOT NULL DEFAULT '{}'::jsonb,
  status          TEXT NOT NULL DEFAULT 'SENT',
  created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_notifications_user ON notifications.notifications(user_id, created_at DESC);

CREATE TABLE IF NOT EXISTS notifications.processed_events (
  event_id        TEXT NOT NULL,
  consumer_group  TEXT NOT NULL,
  event_type      TEXT NOT NULL,
  processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (event_id, consumer_group)
);
