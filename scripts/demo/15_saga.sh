#!/bin/bash
# SCÉNARIO SAGA : commande payée / paiement refusé (> 200 €, stock rendu = compensation) / stock insuffisant (409).
. "$(dirname "$0")/lib.sh"
isolate
title "Saga de commande et compensation" "commande payée, paiement refusé (298 €), stock insuffisant" "paid ; payment_failed avec stock rendu ; 409"
ADM=$(login admin@market.test); CUST=$(login customer@market.test)
echo; echo "1) Commande normale : produit 9 x1 (12,90 €)"
call POST /v1/orders "$CUST" '{"customer_id":1,"lines":[{"product_id":9,"quantity":1}]}' "Idempotency-Key: $(uuid)"
expect "commande créée" "$CODE" 201; expect "statut payée" "$(jget 'd["status"]')" paid
echo; echo "2) Paiement refusé : produit 6 x2 = 298 € (limite 200 €)"
echo "${C_DIM}\$ curl -s $GW/v1/inventory/6 -H \"Authorization: Bearer \$TOKEN\"   (stock avant)${C_OFF}"
BEFORE=$(stock_of 6 "$ADM"); echo "  stock avant : $BEFORE"
call POST /v1/orders "$CUST" '{"customer_id":1,"lines":[{"product_id":6,"quantity":2}]}' "Idempotency-Key: $(uuid)"
expect "statut paiement refusé" "$(jget 'd["status"]')" payment_failed
echo "  raison : $(jget 'd["failure_reason"]')"
sleep 1
echo "${C_DIM}\$ curl -s $GW/v1/inventory/6 -H \"Authorization: Bearer \$TOKEN\"   (stock après)${C_OFF}"
AFTER=$(stock_of 6 "$ADM"); echo "  stock après : $AFTER"
expect "stock rendu après le refus (compensation)" "$AFTER" "$BEFORE"
echo; echo "3) Stock insuffisant : produit 10 x100 (35 en stock au total)"
call POST /v1/orders "$CUST" '{"customer_id":1,"lines":[{"product_id":10,"quantity":100}]}' "Idempotency-Key: $(uuid)"
expect "refusé avec 409" "$CODE" 409
echo "  code d'erreur : $(jget 'd.get("code")')"
echo; echo "4) Quantité invalide : x0"
call POST /v1/orders "$CUST" '{"customer_id":1,"lines":[{"product_id":1,"quantity":0}]}' "Idempotency-Key: $(uuid)"
expect "refusé (validation 422)" "$CODE" 422
finish
