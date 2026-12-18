#!/bin/bash
# DÉMO SATURATION D'ENTREPÔT : on remplit l'entrepôt de Marseille au-delà de 90 % -> Spark calcule le taux de remplissage -> alerte « entrepôt saturé »,
# puis on remet le stock comme avant.
. "$(dirname "$0")/lib.sh"
intro "DÉMO : ENTREPÔT SATURÉ" \
  "Situation : un entrepôt se remplit presque complètement (plus de 90 % de sa capacité)." \
  "Ce qui va se passer : le stock de Marseille passe de 45 % à 95 % ; Spark calcule le taux de remplissage ; le stock est remis comme avant à la fin." \
  "À regarder : Console > Logistique > alerte « Entrepôt … saturé » (environ 1 à 2 min) ; le terminal affiche aussi l'alerte."
isolate
cd "$ROOT"
WH="${1:-4}"; PRODUCT=1
sql() { docker compose exec -T postgres psql -U postgres -d market -Atc "$1"; }
ADMIN=$(login admin@market.test)
put() { curl -fsS -X PUT "$GW/v1/inventory/$PRODUCT" -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' -d "{\"warehouse_id\":$WH,\"quantity\":$1}" >/dev/null; }

IFS='|' read -r NAME CAP UNITS < <(sql "select w.name, w.capacity_units, coalesce(sum(s.quantity),0) from inventory.warehouses w left join inventory.stock s on s.warehouse_id=w.id where w.id=$WH group by w.name, w.capacity_units")
Q=$(sql "select quantity from inventory.stock where product_id=$PRODUCT and warehouse_id=$WH"); Q="${Q:-0}"
TARGET=$(python3 -c "import math; print(math.ceil($CAP*0.95))")
NEW=$(( Q + TARGET - UNITS ))
echo ">>> 1) $NAME : $UNITS unités sur $CAP de capacité ($(python3 -c "print(round($UNITS*100/$CAP,1))") %)"
if [ "$NEW" -le "$Q" ]; then echo "Cet entrepôt est déjà au-dessus de 90 % : choisissez-en un autre (ex. : $0 4)."; exit 1; fi
trap 'put "$Q" 2>/dev/null || true' EXIT      # le stock est remis comme avant, même en cas d'erreur
START=$(sql "select now()")
echo ">>> 2) On ajoute du stock (produit $PRODUCT : $Q -> $NEW) pour monter à 95 % : événement envoyé dans Kafka (market.stock)"
put "$NEW"
echo ">>> 3) Attente de l'alerte (Spark calcule le remplissage par fenêtre de 1 min, max 150 s)..."
FOUND=""
for i in $(seq 1 50); do
  FOUND=$(sql "select title from analytics.alerts where alert_type='warehouse_saturation' and entity_id='$WH' and raised_at > '$START' order by raised_at desc limit 1")
  [ -n "$FOUND" ] && break; sleep 3
done
if [ -n "$FOUND" ]; then echo "ALERTE LEVÉE : $FOUND   (visible dans l'onglet Logistique)"
else
  OLD=$(sql "select title from analytics.alerts where alert_type='warehouse_saturation' and entity_id='$WH' and raised_at > now() - interval '6 minutes' limit 1")
  [ -n "$OLD" ] && echo "Alerte déjà présente (dédoublonnage sur 5 min) : $OLD" || { echo "Aucune alerte après 150 s : Spark tourne-t-il ? (docker compose logs spark-streaming)"; exit 1; }
fi
echo ">>> 4) Stock remis comme avant ($NEW -> $Q)"
