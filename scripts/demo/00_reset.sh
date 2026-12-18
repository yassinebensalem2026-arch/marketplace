#!/bin/bash
# REMISE À ZÉRO DES DÉMOS.
#   ./00_reset.sh        -> légère : arrête le simulateur, rétablit le Paiement, relance les services arrêtés. Les données restent.
#   ./00_reset.sh full   -> complète : efface TOUTES les données (volumes) et redémarre comme au premier lancement (données de départ du seed).
. "$(dirname "$0")/lib.sh"
cd "$ROOT"
MODE="${1:-light}"

if [ "$MODE" = "full" ]; then
  echo "ATTENTION : cela efface toutes les données (commandes, stock, alertes, lac de données, Kafka) et repart du seed."
  echo "Le fichier .env (mots de passe) est conservé."
  read -r -p "Tapez OUI pour continuer : " ANS
  [ "$ANS" = "OUI" ] || { echo "Annulé, rien n'a été modifié."; exit 0; }
  docker compose --profile demo down -v --remove-orphans
  docker compose up -d --build
  echo "Plateforme remise à l'état initial. Attendez ~1 min que tous les services soient « healthy » (docker compose ps)."
  exit 0
fi

echo "1) Arrêt du simulateur de trafic"
docker compose --profile demo rm -sf simulator >/dev/null 2>&1 || true
echo "2) Paiement rétabli (latence 0, erreurs 0)"
( ADMIN=$(login admin@market.test) && curl -fsS -X POST "$GW/v1/payments/chaos/config" -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
    -d '{"latency_ms":0,"error_rate":0}' >/dev/null && echo "   ok" ) || echo "   (Paiement injoignable pour l'instant : réessayez après l'étape 3)"
echo "3) Relance des services arrêtés par une démo (Stock, Spark...)"
docker compose up -d
echo "Terminé. Les commandes déjà créées restent. Pour tout effacer : make reset-all"
