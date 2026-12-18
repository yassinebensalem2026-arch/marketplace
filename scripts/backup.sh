#!/usr/bin/env bash
# Sauvegarde logique PostgreSQL (pg_dump format custom) + MongoDB (mongodump archive) dans ./backups
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && set -a && . ./.env && set +a
TS=$(date +%Y%m%d-%H%M%S)
mkdir -p backups
docker compose exec -T postgres pg_dump -U postgres -Fc market > "backups/pg-$TS.dump"
docker compose exec -T mongo mongodump --quiet -u "${MONGO_ROOT_USER:-root}" -p "$MONGO_ROOT_PASSWORD" --authenticationDatabase admin --db market --archive > "backups/mongo-$TS.archive"
echo "Sauvegardes écrites : backups/pg-$TS.dump  backups/mongo-$TS.archive"
