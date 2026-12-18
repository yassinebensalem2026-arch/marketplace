#!/bin/bash
# SCÉNARIO ACCUEIL PUBLIC : le catalogue se lit sans compte, mais tout le reste exige un compte ; une identité envoyée par le client n'est jamais crue.
. "$(dirname "$0")/lib.sh"
isolate
title "Accueil public et commande protégée" "accueil sans compte, commande sans compte, en-têtes d'identité usurpés" "catalogue 200, tout le reste 401, vitrine en lecture seule"
echo; echo "1) Pages web"
for p in / /console.html; do c=$(curl -s -o /dev/null -w '%{http_code}' "$GW$p"); echo "${C_DIM}\$ curl -s -o /dev/null -w '%{http_code}' $GW$p${C_OFF} -> $c"; expect "page $p servie" "$c" 200; done
echo; echo "2) Catalogue public, sans jeton"
call GET /v1/public/products ""
expect "catalogue visible sans compte" "$CODE" 200
N=$(jget 'len(d)'); expect_ge "au moins un produit" "$N" 1
echo "  champs exposés : $(jget 'sorted(d[0].keys())')"
echo; echo "3) Tout le reste exige un compte"
call POST /v1/orders "" '{"customer_id":1,"lines":[{"product_id":1,"quantity":1}]}' "Idempotency-Key: $(uuid)"; expect "commander sans compte" "$CODE" 401
call GET /graphql "";                         expect "GraphQL sans compte" "$CODE" 401
call GET /v1/dashboard/summary "";            expect "tableau de bord sans compte" "$CODE" 401
call GET /v1/inventory "";                    expect "stock sans compte" "$CODE" 401
echo; echo "4) Usurpation : le client prétend être admin via des en-têtes (ignorés par la passerelle)"
call GET /v1/dashboard/summary "" "" "X-User-Id: admin@market.test" "X-User-Roles: admin"
expect "en-têtes falsifiés sans jeton" "$CODE" 401
call GET /v1/public/products "" "" "X-User-Roles: admin"
expect "la vitrine ignore ces en-têtes (toujours en lecture seule)" "$CODE" 200
echo; echo "5) La vitrine est en lecture seule"
call POST /v1/public/products "" '{"name":"x"}'
expect "écriture refusée (405 ou 404)" "$([ "$CODE" = 405 -o "$CODE" = 404 ] && echo ok)" ok
finish
