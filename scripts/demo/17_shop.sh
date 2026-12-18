#!/bin/bash
# SCÉNARIO PARCOURS BOUTIQUE : visiteur -> catalogue -> connexion client -> commande -> "Mes commandes" ; puis le personnel voit la commande.
. "$(dirname "$0")/lib.sh"
isolate
title "Parcours client de bout en bout" "visiteur, connexion client, commande, « Mes commandes », vue admin" "la commande est dans la liste du client et visible côté admin"
echo; echo "1) Visiteur : catalogue sans compte"
call GET "/v1/public/products?limit=3" ""; expect "catalogue lisible" "$CODE" 200
echo; echo "2) Connexion du client"
call POST /v1/auth/login "" "{\"email\":\"customer@market.test\",\"password\":\"$DEMO_USER_PASSWORD\"}"
expect "connexion client" "$CODE" 200; TOKEN=$(jget 'd["access_token"]'); expect "rôle = customer" "$(jget 'd["roles"]')" "['customer']"
echo; echo "3) Commande (produit 9 x1)"
call POST /v1/orders "$TOKEN" '{"customer_id":999,"lines":[{"product_id":9,"quantity":1}]}' "Idempotency-Key: $(uuid)"
expect "commande acceptée" "$CODE" 201; ID=$(jget 'd["id"]'); echo "  commande n°$ID"
expect "client forcé sur le compte de la boutique (customer_id=999 ignoré)" "$([ "$(jget 'd["customer_id"]')" != 999 ] && echo ok)" ok
echo; echo "4) « Mes commandes »"
call GET "/v1/orders?limit=50" "$TOKEN"
expect "la commande est dans la liste du client" "$(jget "any(o['id']==$ID for o in d)")" True
echo; echo "5) Côté personnel : l'admin voit la même commande"
ADM=$(login admin@market.test); call GET "/v1/orders/$ID" "$ADM"
expect "visible dans la console (onglet Commandes)" "$CODE" 200
finish
