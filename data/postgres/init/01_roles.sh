#!/bin/sh
# Crée un rôle PostgreSQL par service (principe du moindre droit).
# Les mots de passe viennent des variables d'environnement (fichier .env, jamais versionné).
set -eu

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v auth_pw="$PG_AUTH_PASSWORD" \
  -v orders_pw="$PG_ORDERS_PASSWORD" \
  -v inventory_pw="$PG_INVENTORY_PASSWORD" \
  -v payments_pw="$PG_PAYMENTS_PASSWORD" \
  -v dashboard_pw="$PG_DASHBOARD_PASSWORD" \
  -v spark_pw="$PG_SPARK_PASSWORD" \
  -v lake_pw="$PG_LAKE_PASSWORD" <<'EOSQL'
CREATE ROLE auth_svc      LOGIN PASSWORD :'auth_pw';
CREATE ROLE orders_svc    LOGIN PASSWORD :'orders_pw';
CREATE ROLE inventory_svc LOGIN PASSWORD :'inventory_pw';
CREATE ROLE payments_svc  LOGIN PASSWORD :'payments_pw';
CREATE ROLE dashboard_svc LOGIN PASSWORD :'dashboard_pw';
CREATE ROLE spark_writer  LOGIN PASSWORD :'spark_pw';   -- écrit le schéma analytics (Spark Streaming + batch)
CREATE ROLE lake_reader   LOGIN PASSWORD :'lake_pw';    -- lecture seule pour l'ingestion batch du lac
EOSQL
