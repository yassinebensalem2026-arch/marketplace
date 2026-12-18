#!/bin/bash
# DÉMO ALERTE RUPTURE : on met un produit presque à zéro puis on le commande en rafale -> Spark détecte la rupture imminente -> alerte dans l'onglet Logistique.
# Le script attend l'alerte, l'affiche, puis remet le stock comme avant (le test ne laisse rien derrière lui).
. "$(dirname "$0")/lib.sh"
intro "DÉMO : ALERTE DE RUPTURE DE STOCK" \
  "Situation : un produit n'a presque plus de stock et plusieurs clients le commandent." \
  "Ce qui va se passer : le stock est mis à 12, 10 commandes sont passées ; chaque vente part dans Kafka, Spark calcule la vitesse des ventes." \
  "À regarder : Console > Logistique > alerte « Rupture imminente » (environ 1 min)."
isolate
PRODUCT="${1:-3}"
sql() { docker compose -f "$ROOT/docker-compose.yml" exec -T postgres psql -U postgres -d market -Atc "$1"; }
ADMIN=$(login admin@market.test); SVC=$(svc_token)
put() { curl -fsS -X PUT "$GW/v1/inventory/$PRODUCT" -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' -d "{\"warehouse_id\":1,\"quantity\":$1}" >/dev/null; }
Q0=$(sql "select quantity from inventory.stock where product_id=$PRODUCT and warehouse_id=1"); Q0="${Q0:-0}"
trap 'put "$Q0" 2>/dev/null || true' EXIT      # stock remis comme avant, même en cas d'erreur
START=$(sql "select now()")
echo "1) Stock du produit $PRODUCT ramené à 12 unités (entrepôt 1), avant : $Q0"
put 12
echo "2) Rafale de commandes sur ce produit :"
for i in $(seq 1 10); do order "$SVC" "$PRODUCT" 1; sleep 0.5; done; echo
echo "3) Attente de l'alerte « rupture imminente » (Spark, topic market.alerts), max 150 s..."
FOUND=""
for i in $(seq 1 50); do
  FOUND=$(sql "select title from analytics.alerts where alert_type='stock_out_imminent' and entity_id='$PRODUCT' and raised_at > '$START' order by raised_at desc limit 1")
  [ -n "$FOUND" ] && break; sleep 3
done
if [ -n "$FOUND" ]; then echo "ALERTE LEVÉE : $FOUND   (onglet Logistique)"
else
  OLD=$(sql "select title from analytics.alerts where alert_type='stock_out_imminent' and entity_id='$PRODUCT' and raised_at > now() - interval '6 minutes' limit 1")
  [ -n "$OLD" ] && echo "Alerte déjà présente (dédoublonnage sur 5 min) : $OLD" || { echo "Aucune alerte après 150 s : Spark tourne-t-il ? (docker compose logs spark-streaming)"; exit 1; }
fi
echo "4) Stock remis comme avant ($Q0)"
