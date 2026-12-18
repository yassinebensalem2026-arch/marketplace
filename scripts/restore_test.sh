#!/usr/bin/env bash
# Test de restauration : on sauvegarde, on restaure dans des bases séparées, puis on compare les volumes.
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && set -a && . ./.env && set +a
./scripts/backup.sh
PG=$(ls -t backups/pg-*.dump | head -1); MG=$(ls -t backups/mongo-*.archive | head -1)
PSQL=(docker compose exec -T postgres psql -U postgres -v ON_ERROR_STOP=1 -tA)
FAIL=0

echo "--- Restauration PostgreSQL dans la base market_restore"
"${PSQL[@]}" -d postgres -c "DROP DATABASE IF EXISTS market_restore" -c "CREATE DATABASE market_restore"
docker compose exec -T postgres pg_restore -U postgres -d market_restore --no-owner --role=postgres < "$PG" 2>/dev/null || true
for T in orders.orders orders.order_lines inventory.stock payments.payments; do
  A=$("${PSQL[@]}" -d market -c "SELECT count(*) FROM $T"); B=$("${PSQL[@]}" -d market_restore -c "SELECT count(*) FROM $T")
  printf "%-22s source=%-8s restauré=%-8s %s\n" "$T" "$A" "$B" "$([ "$A" = "$B" ] && echo OK || echo ECART)"
  [ "$A" = "$B" ] || FAIL=1
done
echo "--- Restauration MongoDB dans la base market_restore"
docker compose exec -T mongo mongorestore --quiet -u "${MONGO_ROOT_USER:-root}" -p "$MONGO_ROOT_PASSWORD" --authenticationDatabase admin \
  --archive --nsFrom 'market.*' --nsTo 'market_restore.*' --drop < "$MG"
A=$(docker compose exec -T mongo mongosh --quiet -u "${MONGO_ROOT_USER:-root}" -p "$MONGO_ROOT_PASSWORD" --authenticationDatabase admin market --eval 'db.catalog.countDocuments()')
B=$(docker compose exec -T mongo mongosh --quiet -u "${MONGO_ROOT_USER:-root}" -p "$MONGO_ROOT_PASSWORD" --authenticationDatabase admin market_restore --eval 'db.catalog.countDocuments()')
printf "%-22s source=%-8s restauré=%-8s %s\n" "mongo catalog" "$A" "$B" "$([ "$A" = "$B" ] && echo OK || echo ECART)"
[ "$A" = "$B" ] || FAIL=1
exit $FAIL      # code de sortie non nul s'il y a un écart : utilisable par make test-api-backup
