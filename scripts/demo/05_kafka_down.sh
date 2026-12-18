#!/bin/bash
# DÉMO PANNE DE KAFKA : on arrête Kafka, les commandes continuent (les événements attendent dans la table « outbox »),
# on relance Kafka, tout est publié : zéro événement perdu.
. "$(dirname "$0")/lib.sh"
intro "DÉMO : PANNE DE KAFKA" \
  "Situation : Kafka, qui transporte tous les événements, s'arrête." \
  "Ce qui va se passer : 10 commandes sont passées quand même (201) ; leurs événements attendent dans la table outbox, puis partent quand Kafka revient." \
  "À regarder : Grafana > Market — Kafka > « Brokers » (0) puis section 5 > « Événements en attente dans l'outbox » (monte puis retombe à 0) ; terminal : « RÉSULTAT : OK »."
isolate
cd "$ROOT"
sql() { docker compose exec -T postgres psql -U postgres -d market -Atc "$1"; }
pending() { sql "select (select count(*) from orders.outbox where published_at is null) + (select count(*) from inventory.outbox where published_at is null)"; }
restore() { docker compose start kafka >/dev/null 2>&1 || true; docker compose up -d >/dev/null 2>&1 || true; }
trap restore EXIT       # même en cas d'erreur ou de Ctrl+C : Kafka est relancé

SVC=$(svc_token)
echo ">>> 1) Avant la panne : événements en attente d'envoi = $(pending)"

echo ">>> 2) docker compose stop kafka"
docker compose stop kafka
echo ">>> 3) 10 commandes PENDANT la panne de Kafka :"
IDS=""; OK=0
for i in $(seq 1 10); do
  R=$(curl -sS -m 25 -w '\n%{http_code}' -X POST "$GW/v1/orders" -H "Authorization: Bearer $SVC" -H 'Content-Type: application/json' \
      -H "Idempotency-Key: $(python3 -c 'import uuid;print(uuid.uuid4())')" \
      -d "{\"customer_id\":$((RANDOM % 200 + 1)),\"lines\":[{\"product_id\":$((RANDOM % 12 + 1)),\"quantity\":1}]}") || R=$'\n000'
  CODE=$(echo "$R" | tail -1); BODY=$(echo "$R" | sed '$d'); if [ "$CODE" = "201" ] || [ "$CODE" = "200" ]; then printf '%s ' "$CODE"; else printf '%s(%s) ' "$CODE" "$(echo "$BODY" | python3 -c 'import sys,json; print(json.load(sys.stdin).get("code","?"))' 2>/dev/null || echo "?")"; fi
  if [ "$CODE" = "201" ] || [ "$CODE" = "200" ]; then OK=$((OK+1)); IDS="$IDS,$(echo "$BODY" | python3 -c 'import sys,json; print(json.load(sys.stdin)["id"])')"; fi
done; echo
IDS="${IDS#,}"
echo "$OK commande(s) acceptée(s) malgré la panne (201 attendus : Kafka n'est pas nécessaire pour commander)."
sleep 5
echo ">>> 4) Événements en attente dans l'outbox (ils ne peuvent pas partir) = $(pending)"

echo ">>> 5) docker compose start kafka"
docker compose start kafka
for i in $(seq 1 45); do
  [ "$(docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q kafka)" 2>/dev/null)" = "healthy" ] && break; sleep 2
done
echo ">>> 6) Attente de la publication des événements en attente (max 90 s)..."
for i in $(seq 1 45); do [ "$(pending)" = "0" ] && break; sleep 2; done
LEFT=$(pending)
echo ">>> 7) Événements encore en attente = $LEFT"
if [ -n "$IDS" ]; then
  SENT=$(sql "select count(*) from orders.outbox where published_at is not null and key = any(string_to_array('$IDS', ','))")
  echo "    Événements de commande publiés pour ces $OK commandes : $SENT"
  [ "$LEFT" = "0" ] && [ "$SENT" -ge "$OK" ] && echo "RÉSULTAT : OK — aucune perte, tout est parti vers Kafka après le retour." || { echo "RÉSULTAT : KO — vérifier (docker compose logs orders-service kafka)"; exit 1; }
else
  echo "RÉSULTAT : KO — aucune commande n'a été acceptée pendant la panne."; exit 1
fi
