-- =====================================================================
-- Données de démonstration : clients, entrepôts, stock, historique de
-- 20 000 commandes sur 90 jours (pour les EXPLAIN et le lac batch).
-- Exécuté une seule fois, à la première création du volume PostgreSQL.
-- =====================================================================

-- ------------------------------------------------------------- clients
INSERT INTO orders.customers (email, full_name)
SELECT lower(fn) || '.' || lower(ln) || g || '@example.com', fn || ' ' || left(ln, 1) || '.'
FROM generate_series(1, 200) AS g,
     LATERAL (SELECT (ARRAY['Claire','Yanis','Sophie','Marc','Inès','Hugo','Léa','Karim','Emma','Louis',
                            'Camille','Nathan','Chloé','Adam','Jade','Lucas','Manon','Noah','Sarah','Théo'])[1 + (g % 20)] AS fn,
                     (ARRAY['Martin','Bernard','Dubois','Thomas','Robert','Richard','Petit','Durand','Leroy','Moreau',
                            'Simon','Laurent','Lefebvre','Michel','Garcia'])[1 + ((g * 7) % 15)] AS ln) AS n;

-- Le client n°1 est le client de la boutique (compte customer@market.test) : on lui donne un nom reconnaissable.
UPDATE orders.customers SET full_name = 'Client Démo', email = 'customer@market.test' WHERE id = 1;

-- ----------------------------------------------------- entrepôts + stock
INSERT INTO inventory.warehouses (id, name, capacity_units) VALUES
  (1, 'Entrepôt Paris Nord', 1), (2, 'Entrepôt Lyon Sud', 1), (3, 'Entrepôt Lille', 1), (4, 'Entrepôt Marseille', 1);

-- 12 produits (mêmes product_id que la collection MongoDB), répartis entre les entrepôts.
INSERT INTO inventory.stock (product_id, warehouse_id, quantity)
SELECT p.id, w.id, GREATEST(1, round(p.qty * w.share)::int)
FROM (VALUES (1,90),(2,70),(3,150),(4,110),(5,60),(6,40),(7,80),(8,65),(9,200),(10,35),(11,75),(12,120)) AS p(id, qty)
CROSS JOIN (VALUES (1, 0.35), (2, 0.25), (3, 0.20), (4, 0.20)) AS w(id, share);

-- Capacités calibrées pour un remplissage initial réaliste : 91 %, 61 %, 78 %, 45 %.
UPDATE inventory.warehouses w
SET capacity_units = ceil(s.used / t.target)::int
FROM (SELECT warehouse_id, sum(quantity)::numeric AS used FROM inventory.stock GROUP BY warehouse_id) s,
     (VALUES (1, 0.91), (2, 0.61), (3, 0.78), (4, 0.45)) AS t(id, target)
WHERE w.id = s.warehouse_id AND t.id = w.id;

-- --------------------------------------------- historique de commandes
CREATE TEMP TABLE _prices (product_id INT, cents INT);
INSERT INTO _prices VALUES (1,8999),(2,7400),(3,2490),(4,3990),(5,5900),(6,14900),(7,6900),(8,8900),(9,1290),(10,12900),(11,4900),(12,3490);

CREATE TEMP TABLE _h AS
SELECT g AS id, 1 + (g % 200) AS customer_id,
       now() - (random() * interval '90 days') AS created_at,
       random() AS r
FROM generate_series(1, 20000) AS g;

CREATE TEMP TABLE _hl AS
SELECT h.id, n AS line_no, h.created_at, pr.product_id, CASE WHEN (h.id + n) % 7 = 0 THEN 2 ELSE 1 END AS qty, pr.cents
FROM _h h
CROSS JOIN generate_series(1, 2) AS n
JOIN _prices pr ON pr.product_id = 1 + ((h.id * 7 + n * 5) % 12)
WHERE n = 1 OR h.r > 0.4;

-- Règle du service Paiement : refus au-dessus de 200 EUR (20 000 centimes).
INSERT INTO orders.orders (id, customer_id, status, total_cents, created_at, updated_at)
SELECT h.id, h.customer_id,
       CASE WHEN t.total > 20000 THEN 'payment_failed'
            WHEN h.created_at < now() - interval '3 days' THEN 'delivered'
            ELSE 'paid' END,
       t.total, h.created_at, h.created_at
FROM _h h JOIN (SELECT id, sum(qty * cents) AS total FROM _hl GROUP BY id) t ON t.id = h.id;

INSERT INTO orders.order_lines (order_id, order_created_at, line_no, product_id, quantity, unit_price_cents)
SELECT id, created_at, line_no, product_id, qty, cents FROM _hl;

INSERT INTO payments.payments (order_id, amount_cents, status, reason, created_at)
SELECT o.id, o.total_cents,
       CASE WHEN o.status = 'payment_failed' THEN 'refused' ELSE 'approved' END,
       CASE WHEN o.status = 'payment_failed' THEN 'amount_exceeds_limit' END,
       o.created_at
FROM orders.orders o WHERE o.total_cents > 0;

ANALYZE;
