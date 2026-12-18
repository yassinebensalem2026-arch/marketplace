#!/bin/bash
# SCÉNARIO IDEMPOTENCE : le même clic envoyé plusieurs fois (réseau lent, double clic) ne crée qu'UNE commande.
. "$(dirname "$0")/lib.sh"
isolate
title "Idempotence des commandes" "la même commande envoyée 5 fois avec la même Idempotency-Key" "une seule commande créée (201 puis 200, même numéro)"
CUST=$(login customer@market.test); KEY=$(uuid)
echo; echo "1) Même commande envoyée 5 fois avec la MÊME clé ($KEY)"
IDS=""; for i in 1 2 3 4 5; do
  call POST /v1/orders "$CUST" '{"customer_id":1,"lines":[{"product_id":9,"quantity":1}]}' "Idempotency-Key: $KEY"
  IDS="$IDS $(jget 'd["id"]')"; [ "$i" = 1 ] && FIRST=$CODE
done
expect "1er envoi : commande créée" "$FIRST" 201
expect "un seul numéro de commande pour les 5 envois" "$(echo $IDS | tr ' ' '\n' | sort -u | wc -l | tr -d ' ')" 1
echo; echo "2) Même commande avec une NOUVELLE clé"
call POST /v1/orders "$CUST" '{"customer_id":1,"lines":[{"product_id":9,"quantity":1}]}' "Idempotency-Key: $(uuid)"
expect "nouvelle clé : nouvelle commande" "$CODE" 201
NEW=$(jget 'd["id"]'); [ "$NEW" != "$(echo $IDS | awk '{print $1}')" ] && echo "${C_OK}PASS${C_OFF} numéro différent ($NEW)" || { echo "${C_KO}FAIL${C_OFF} même numéro"; FAILS=$((FAILS+1)); }
finish
