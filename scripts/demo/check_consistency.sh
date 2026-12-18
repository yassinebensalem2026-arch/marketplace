#!/bin/bash
# make check : vérifie les invariants (SQL) et la santé de la plateforme (curl). Chaque commande est affichée avant son résultat.
. "$(dirname "$0")/lib.sh"
cd "$ROOT"
q() { docker compose exec -T postgres psql -U postgres -d market -Atc "$1"; }
fail=0
chk() {  # chk "libellé" "requête SQL" -> attend 0
  echo "${C_DIM}\$ docker compose exec -T postgres psql -U postgres -d market -Atc \"$2\"${C_OFF}"
  v=$(q "$2"); if [ "$v" = "0" ]; then echo "  ${C_OK}OK${C_OFF}   $1 (résultat : 0)"; else echo "  ${C_KO}KO${C_OFF}   $1 (résultat : $v)"; fail=1; fi
}
echo "${C_B}== Invariants de données (PostgreSQL) ==${C_OFF}"
chk "pas d'alerte en double"          'select count(*) from (select dedupe_key from analytics.alerts group by 1 having count(*)>1) t'
chk "pas de stock négatif"            'select count(*) from inventory.stock where quantity < 0'
chk "pas de commande pending > 2 min" "select count(*) from orders.orders where status='pending' and created_at < now() - interval '2 minutes'"
chk "1 paiement max par commande"     'select count(*) from (select order_id from payments.payments group by 1 having count(*)>1) t'
chk "outbox vidée (< 50 en attente)"  "select greatest(count(*)-50,0) from orders.outbox where published_at is null"
chk "aucune clé étrangère entre services" "select count(*) from information_schema.table_constraints tc join information_schema.constraint_column_usage cu on cu.constraint_name=tc.constraint_name where tc.constraint_type='FOREIGN KEY' and tc.table_schema <> cu.table_schema"
echo; echo "${C_B}== Santé de la plateforme (curl) ==${C_OFF}"
hc() {  # hc "libellé" URL attendu [options curl]
  c=$(curl -s -o /dev/null -w '%{http_code}' "${@:4}" "$2"); echo "${C_DIM}\$ curl -s -o /dev/null -w '%{http_code}' ${*:4} $2${C_OFF}"
  if [ "$c" = "$3" ]; then echo "  ${C_OK}OK${C_OFF}   $1 (HTTP $c)"; else echo "  ${C_KO}KO${C_OFF}   $1 (HTTP $c, attendu $3)"; fail=1; fi
}
hc "passerelle nginx vivante"       "$GW/healthz" 200
hc "accueil servi"                  "$GW/" 200
hc "catalogue public"               "$GW/v1/public/products?limit=1" 200
hc "API protégée sans jeton = 401"  "$GW/v1/orders" 401
TOKEN=$(login admin@market.test 2>/dev/null) && hc "connexion admin + tableau de bord" "$GW/v1/dashboard/summary" 200 -H "Authorization: Bearer $TOKEN" || { echo "  ${C_KO}KO${C_OFF}   connexion admin impossible"; fail=1; }
hc "Prometheus prêt"                "http://localhost:9090/-/ready" 200
hc "Grafana répond"                 "http://localhost:3000/api/health" 200
echo; if [ $fail = 0 ]; then echo "${C_OK}${C_B}RÉSULTAT : tout est OK${C_OFF}"; else echo "${C_KO}${C_B}RÉSULTAT : au moins une vérification est KO${C_OFF}"; fi
exit $fail
