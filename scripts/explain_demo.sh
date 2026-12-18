#!/usr/bin/env bash
# Volet 1 : requête avant / après index avec EXPLAIN ANALYZE (partitionnement visible : les partitions hors période sont élaguées).
set -euo pipefail
cd "$(dirname "$0")/.."
PSQL=(docker compose exec -T postgres psql -U postgres -d market -v ON_ERROR_STOP=1)
Q="EXPLAIN (ANALYZE, COSTS OFF, SUMMARY ON) SELECT id, total_cents, status FROM orders.orders WHERE customer_id = 42 AND created_at >= now() - interval '30 days' ORDER BY created_at DESC"

echo "=== 1. SANS index (customer_id, created_at) ==="
"${PSQL[@]}" -qc "DROP INDEX IF EXISTS orders.orders_customer_created_idx" -c "$Q"
echo
echo "=== 2. AVEC index (customer_id, created_at DESC) ==="
"${PSQL[@]}" -qc "CREATE INDEX orders_customer_created_idx ON orders.orders (customer_id, created_at DESC)" -qc "ANALYZE orders.orders" -c "$Q"
echo
echo "=== 3. Partitions de orders.orders et lignes par partition ==="
"${PSQL[@]}" -c "SELECT tableoid::regclass AS partition, count(*) FROM orders.orders GROUP BY 1 ORDER BY 1"
