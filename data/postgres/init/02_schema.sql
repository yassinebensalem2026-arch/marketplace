-- =====================================================================
-- Market : un serveur PostgreSQL, un schéma + un rôle par service.
-- Aucune clé étrangère entre schémas : product_id / order_id sont des
-- liens logiques vérifiés par le code (voir ADR-001).
-- Les prix et montants sont en centimes (entiers) partout.
-- =====================================================================
ALTER DATABASE market SET timezone TO 'UTC';
REVOKE ALL ON SCHEMA public FROM PUBLIC;

CREATE SCHEMA auth      AUTHORIZATION auth_svc;
CREATE SCHEMA orders    AUTHORIZATION orders_svc;
CREATE SCHEMA inventory AUTHORIZATION inventory_svc;
CREATE SCHEMA payments  AUTHORIZATION payments_svc;
CREATE SCHEMA analytics AUTHORIZATION spark_writer;

ALTER ROLE auth_svc      SET search_path = auth;
ALTER ROLE orders_svc    SET search_path = orders;
ALTER ROLE inventory_svc SET search_path = inventory;
ALTER ROLE payments_svc  SET search_path = payments;
ALTER ROLE spark_writer  SET search_path = analytics;
ALTER ROLE dashboard_svc SET search_path = analytics;

-- ---------------------------------------------------------------- auth
SET ROLE auth_svc;
CREATE TABLE auth.users (
  id            BIGSERIAL PRIMARY KEY,
  email         TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,                    -- bcrypt, jamais en clair
  is_service    BOOLEAN NOT NULL DEFAULT FALSE,   -- compte technique (pas de connexion à l'écran)
  active        BOOLEAN NOT NULL DEFAULT TRUE,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE auth.roles (name TEXT PRIMARY KEY);
CREATE TABLE auth.user_roles (
  user_id BIGINT NOT NULL REFERENCES auth.users(id) ON DELETE CASCADE,
  role    TEXT   NOT NULL REFERENCES auth.roles(name),
  PRIMARY KEY (user_id, role)
);
INSERT INTO auth.roles(name) VALUES ('admin'),('catalog_manager'),('analyst'),('logistics'),('service_account'),('customer');
RESET ROLE;

-- -------------------------------------------------------------- orders
SET ROLE orders_svc;
CREATE TABLE orders.customers (
  id         BIGSERIAL PRIMARY KEY,
  email      TEXT NOT NULL UNIQUE,
  full_name  TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE SEQUENCE orders.order_id_seq START 100000;   -- l'historique chargé au démarrage occupe 1..20000

-- Table partitionnée par mois : la clé primaire doit contenir la clé de partition.
CREATE TABLE orders.orders (
  id             BIGINT      NOT NULL DEFAULT nextval('orders.order_id_seq'),
  customer_id    BIGINT      NOT NULL REFERENCES orders.customers(id),
  status         TEXT        NOT NULL CHECK (status IN ('pending','paid','preparing','delivered','payment_failed','rejected')),
  total_cents    BIGINT      NOT NULL CHECK (total_cents >= 0),
  failure_reason TEXT,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE INDEX orders_customer_created_idx ON orders.orders (customer_id, created_at DESC);
CREATE INDEX orders_status_updated_idx   ON orders.orders (status, updated_at);
CREATE INDEX orders_created_idx          ON orders.orders (created_at DESC);

CREATE TABLE orders.order_lines (
  order_id         BIGINT      NOT NULL,
  order_created_at TIMESTAMPTZ NOT NULL,
  line_no          SMALLINT    NOT NULL,
  product_id       BIGINT      NOT NULL,           -- lien logique vers MongoDB / inventory.stock
  quantity         INTEGER     NOT NULL CHECK (quantity > 0),
  unit_price_cents BIGINT      NOT NULL CHECK (unit_price_cents > 0),
  PRIMARY KEY (order_id, line_no),
  FOREIGN KEY (order_id, order_created_at) REFERENCES orders.orders (id, created_at) ON DELETE CASCADE
);
CREATE INDEX order_lines_product_idx ON orders.order_lines (product_id);

CREATE TABLE orders.idempotency_keys (
  key        TEXT PRIMARY KEY,
  order_id   BIGINT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Outbox transactionnelle : l'événement Kafka est écrit dans la même transaction que la commande.
CREATE TABLE orders.outbox (
  id           BIGSERIAL PRIMARY KEY,
  topic        TEXT        NOT NULL,
  key          TEXT        NOT NULL,
  payload      JSONB       NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ
);
CREATE INDEX orders_outbox_pending_idx ON orders.outbox (id) WHERE published_at IS NULL;

CREATE FUNCTION orders.ensure_partitions(back INT, fwd INT) RETURNS INT
LANGUAGE plpgsql AS $$
DECLARE m DATE; nm TEXT; n INT := 0;
BEGIN
  FOR i IN -back..fwd LOOP
    m  := date_trunc('month', now() + make_interval(months => i))::date;
    nm := format('orders_%s', to_char(m, 'YYYY_MM'));
    IF to_regclass('orders.' || nm) IS NULL THEN
      EXECUTE format('CREATE TABLE orders.%I PARTITION OF orders.orders FOR VALUES FROM (%L) TO (%L)',
                     nm, m, (m + interval '1 month')::date);
      n := n + 1;
    END IF;
  END LOOP;
  RETURN n;
END $$;
SELECT orders.ensure_partitions(4, 3);
RESET ROLE;

-- ----------------------------------------------------------- inventory
SET ROLE inventory_svc;
CREATE TABLE inventory.warehouses (
  id             SMALLINT PRIMARY KEY,
  name           TEXT NOT NULL UNIQUE,
  capacity_units INTEGER NOT NULL CHECK (capacity_units > 0)
);
CREATE TABLE inventory.stock (
  product_id   BIGINT   NOT NULL,                  -- lien logique vers MongoDB catalog.product_id
  warehouse_id SMALLINT NOT NULL REFERENCES inventory.warehouses(id),
  quantity     INTEGER  NOT NULL CHECK (quantity >= 0),   -- jamais de stock négatif
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (product_id, warehouse_id)
);
CREATE INDEX stock_warehouse_idx ON inventory.stock (warehouse_id);
CREATE TABLE inventory.reservations (
  order_id     BIGINT   NOT NULL,                  -- lien logique vers orders.orders
  product_id   BIGINT   NOT NULL,
  warehouse_id SMALLINT NOT NULL,
  quantity     INTEGER  NOT NULL CHECK (quantity > 0),
  status       TEXT     NOT NULL CHECK (status IN ('reserved','confirmed','released')),
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (order_id, product_id, warehouse_id),
  FOREIGN KEY (product_id, warehouse_id) REFERENCES inventory.stock (product_id, warehouse_id)
);
CREATE INDEX reservations_product_idx ON inventory.reservations (product_id);
CREATE INDEX reservations_status_idx  ON inventory.reservations (status, updated_at);
CREATE TABLE inventory.outbox (
  id           BIGSERIAL PRIMARY KEY,
  topic        TEXT        NOT NULL,
  key          TEXT        NOT NULL,
  payload      JSONB       NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ
);
CREATE INDEX inventory_outbox_pending_idx ON inventory.outbox (id) WHERE published_at IS NULL;
RESET ROLE;

-- ------------------------------------------------------------ payments
SET ROLE payments_svc;
CREATE TABLE payments.payments (
  id           BIGSERIAL PRIMARY KEY,
  order_id     BIGINT NOT NULL UNIQUE,             -- UNIQUE = idempotence : un seul paiement par commande
  amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
  status       TEXT   NOT NULL CHECK (status IN ('approved','refused')),
  reason       TEXT,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
RESET ROLE;

-- ----------------------------------------------------------- analytics
-- Schéma de service de la couche temps réel / lakehouse : écrit par Spark, lu par dashboard-service.
SET ROLE spark_writer;
CREATE TABLE analytics.kpi_window (
  window_start    TIMESTAMPTZ PRIMARY KEY,
  window_end      TIMESTAMPTZ NOT NULL,
  orders          INTEGER NOT NULL DEFAULT 0,
  paid_orders     INTEGER NOT NULL DEFAULT 0,
  failed_payments INTEGER NOT NULL DEFAULT 0,
  revenue_cents   BIGINT  NOT NULL DEFAULT 0,
  page_views      INTEGER NOT NULL DEFAULT 0,
  add_to_cart     INTEGER NOT NULL DEFAULT 0,
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE analytics.product_velocity (
  product_id          BIGINT PRIMARY KEY,
  quantity            INTEGER NOT NULL,
  units_5m            INTEGER NOT NULL,
  minutes_to_stockout NUMERIC(10,1),
  window_end          TIMESTAMPTZ NOT NULL,
  updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE analytics.warehouse_fill (
  warehouse_id SMALLINT PRIMARY KEY,
  units        INTEGER NOT NULL,
  capacity     INTEGER NOT NULL,
  fill_pct     NUMERIC(5,1) NOT NULL,
  window_end   TIMESTAMPTZ NOT NULL,
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE analytics.alerts (
  id          BIGSERIAL PRIMARY KEY,
  dedupe_key  TEXT UNIQUE NOT NULL,                -- clé déterministe : un rejeu ne crée pas de doublon
  alert_type  TEXT NOT NULL,
  severity    TEXT NOT NULL,
  entity_id   TEXT NOT NULL,
  title       TEXT NOT NULL,
  details     JSONB NOT NULL DEFAULT '{}'::jsonb,
  event_time  TIMESTAMPTZ NOT NULL,
  raised_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX alerts_raised_idx ON analytics.alerts (raised_at DESC);
CREATE TABLE analytics.dataset_catalog (
  dataset       TEXT PRIMARY KEY,
  zone          TEXT NOT NULL,
  format        TEXT NOT NULL,
  location      TEXT NOT NULL,
  source        TEXT NOT NULL,
  owner         TEXT NOT NULL,
  description   TEXT,
  row_count     BIGINT,
  delta_version BIGINT,
  columns       JSONB,
  upstream      TEXT[],
  quality_score NUMERIC(5,2),
  last_updated  TIMESTAMPTZ NOT NULL
);
CREATE TABLE analytics.quality_report (
  id        BIGSERIAL PRIMARY KEY,
  run_id    TEXT NOT NULL,
  dataset   TEXT NOT NULL,
  rule      TEXT NOT NULL,
  checked   BIGINT NOT NULL,
  failed    BIGINT NOT NULL,
  pass_rate NUMERIC(6,2) NOT NULL,
  run_at    TIMESTAMPTZ NOT NULL
);
CREATE INDEX quality_report_run_idx ON analytics.quality_report (run_at DESC);
RESET ROLE;

-- ---------------------------------------------------------- privilèges
GRANT USAGE ON SCHEMA analytics TO dashboard_svc;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO dashboard_svc;
ALTER DEFAULT PRIVILEGES FOR ROLE spark_writer IN SCHEMA analytics GRANT SELECT ON TABLES TO dashboard_svc;

-- Le lac lit en lecture seule les domaines opérationnels, jamais auth ni payments.
GRANT USAGE ON SCHEMA orders, inventory TO lake_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA orders, inventory TO lake_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE orders_svc    IN SCHEMA orders    GRANT SELECT ON TABLES TO lake_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE inventory_svc IN SCHEMA inventory GRANT SELECT ON TABLES TO lake_reader;
