#!/bin/bash
# SCÉNARIO RÔLES (RBAC) : chaque rôle ne peut faire que ce qui lui est permis (403 sinon). Aucune donnée n'est modifiée.
. "$(dirname "$0")/lib.sh"
isolate
title "Rôles et droits (RBAC)" "client, analyste, logistique, catalogue et admin face aux routes sensibles (aucune donnée modifiée)" "200 aux routes permises, 403 aux autres"
CUST=$(login customer@market.test); AN=$(login analyst@market.test); LOG=$(login logistics@market.test); CAT=$(login catalog@market.test); ADM=$(login admin@market.test)
MUT='{"query":"mutation { createProduct(input:{name:\"x\",category:\"x\",priceCents:100,initialStock:1}){ productId } }"}'

echo; echo "── Client (customer)"
call GET "/v1/orders?limit=1" "$CUST";           expect "peut lister SES commandes" "$CODE" 200
call GET /v1/orders/1 "$CUST";                   expect "ne peut pas lire le détail d'une commande" "$CODE" 403
call GET /v1/dashboard/summary "$CUST";          expect "n'accède pas au tableau de bord" "$CODE" 403
call GET /v1/inventory "$CUST";                  expect "n'accède pas au stock" "$CODE" 403
call PUT /v1/inventory/1 "$CUST" '{"warehouse_id":1,"quantity":999}'; expect "ne peut pas modifier le stock" "$CODE" 403
call GET /v1/admin/users "$CUST";                expect "n'accède pas à l'administration" "$CODE" 403
call POST /graphql "$CUST" "$MUT";               echo "  erreur GraphQL : $(jget 'd["errors"][0]["message"]')"; expect "ne peut pas créer de produit (GraphQL)" "$(jget '"FORBIDDEN" in d["errors"][0]["message"]')" True

echo; echo "── Analyste"
call GET /v1/dashboard/summary "$AN";            expect "lit le tableau de bord" "$CODE" 200
call GET /v1/dashboard/observability "$AN";      expect "lit l'observabilité" "$CODE" 200
call PUT /v1/inventory/1 "$AN" '{"warehouse_id":1,"quantity":999}'; expect "ne modifie pas le stock" "$CODE" 403
call GET /v1/admin/users "$AN";                  expect "n'accède pas à l'administration" "$CODE" 403

echo; echo "── Logistique"
call GET /v1/warehouses "$LOG";                  expect "lit les entrepôts" "$CODE" 200
call GET /v1/dashboard/observability "$LOG";     expect "pas d'observabilité" "$CODE" 403

echo; echo "── Gestionnaire de catalogue"
call GET /v1/dashboard/summary "$CAT";           expect "lit le tableau de bord" "$CODE" 200
call GET /v1/orders "$CAT";                      expect "ne lit pas les commandes" "$CODE" 403

echo; echo "── Administrateur"
call GET /v1/admin/users "$ADM";                 expect "gère les utilisateurs" "$CODE" 200
call GET /v1/dashboard/observability "$ADM";     expect "voit tout" "$CODE" 200
finish
