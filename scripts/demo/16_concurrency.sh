#!/bin/bash
# SCÉNARIO CONCURRENCE : 20 clients commandent EN MÊME TEMPS un produit qui n'a que 5 unités -> exactement 5 commandes acceptées, jamais de stock négatif.
. "$(dirname "$0")/lib.sh"
isolate
title "Concurrence sur le dernier stock" "20 clients simultanés pour 5 unités (produit de test créé puis désactivé)" "exactement 5 commandes acceptées, stock final 0, jamais négatif"
ADM=$(login admin@market.test); SVC=$(svc_token)
echo; echo "1) Création du produit de test avec 5 unités (GraphQL)"
call POST /graphql "$ADM" '{"query":"mutation { createProduct(input:{name:\"TEST concurrence\",category:\"Test\",priceCents:1000,initialStock:5}){ productId } }"}'
PID=$(jget 'd["data"]["createProduct"]["productId"]'); expect "produit créé" "$CODE" 200; echo "  produit n°$PID"
echo; echo "2) 20 commandes simultanées (20 en parallèle), chacune avec sa propre clé"
CMD="seq 1 20 | xargs -P 20 -I{} sh -c 'curl -s -o /dev/null -w \"%{http_code}\\n\" -X POST $GW/v1/orders -H \"Authorization: Bearer \$TOKEN\" -H \"Content-Type: application/json\" -H \"Idempotency-Key: \$(python3 -c \"import uuid;print(uuid.uuid4())\")\" -d \"{\\\"customer_id\\\":1,\\\"lines\\\":[{\\\"product_id\\\":$PID,\\\"quantity\\\":1}]}\"'"
echo "${C_DIM}\$ TOKEN=<jeton service> ; $CMD | sort | uniq -c${C_OFF}"
OUT=$(TOKEN="$SVC" bash -c "$CMD" | sort | uniq -c); echo "$OUT" | sed 's/^/  /'
OK=$(echo "$OUT" | awk '$2==201{print $1}'); KO=$(echo "$OUT" | awk '$2==409{print $1}')
expect "exactement 5 commandes acceptées" "${OK:-0}" 5
expect "les 15 autres refusées (409)" "${KO:-0}" 15
echo; echo "3) Stock restant"
LEFT=$(stock_of "$PID" "$ADM"); echo "${C_DIM}\$ curl -s $GW/v1/inventory/$PID -H \"Authorization: Bearer \$TOKEN\"${C_OFF} -> quantité $LEFT"
expect "stock final = 0, jamais négatif" "$LEFT" 0
echo; echo "4) Nettoyage : le produit de test est archivé"
call POST /graphql "$ADM" "{\"query\":\"mutation { archiveProduct(productId: $PID){ status } }\"}"
expect "produit désactivé (retiré de la vitrine)" "$(jget 'd["data"]["archiveProduct"]["status"]')" inactive
finish
