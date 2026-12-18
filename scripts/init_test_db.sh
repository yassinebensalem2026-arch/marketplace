#!/usr/bin/env bash
# Applique les scripts d'init PostgreSQL sur un serveur existant (CI et tests locaux).
# Variables : PGHOST, PGPORT, PGUSER, PGPASSWORD (superutilisateur). Crée la base "market".
set -euo pipefail
cd "$(dirname "$0")/../data/postgres/init"
export POSTGRES_USER="${PGUSER:-postgres}" POSTGRES_DB=market
export PG_AUTH_PASSWORD=a PG_ORDERS_PASSWORD=o PG_INVENTORY_PASSWORD=i PG_PAYMENTS_PASSWORD=p \
       PG_DASHBOARD_PASSWORD=d PG_SPARK_PASSWORD=s PG_LAKE_PASSWORD=l
psql -v ON_ERROR_STOP=1 -d postgres -qc "DROP DATABASE IF EXISTS market" -qc "CREATE DATABASE market"
export PGDATABASE=market
for r in auth_svc orders_svc inventory_svc payments_svc dashboard_svc spark_writer lake_reader; do
  psql -d postgres -qc "DROP ROLE IF EXISTS $r" 2>/dev/null || true
done
bash 01_roles.sh
psql -q -v ON_ERROR_STOP=1 -f 02_schema.sql
psql -q -v ON_ERROR_STOP=1 -f 03_seed.sql
echo "Base de test prête."
