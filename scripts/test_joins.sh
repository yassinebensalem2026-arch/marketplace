#!/bin/bash
# make test-joins : teste les JOINTURES de la base PostgreSQL « market ».
#   A. jointures avec clé étrangère (à l'intérieur d'un service)      -> aucune ligne orpheline
#   B. jointures logiques entre services (sans clé étrangère)         -> aucune ligne orpheline, montants cohérents
#   C. jointures qui doivent renvoyer des lignes                       -> la jointure fonctionne vraiment
#   D. isolation : un service ne peut pas joindre le schéma d'un autre -> « permission denied »
# Chaque requête est affichée avant son résultat. Code de sortie 0 = tout est OK.
cd "$(dirname "$0")/.."
C_DIM=$'\033[2m'; C_OK=$'\033[32m'; C_KO=$'\033[31m'; C_B=$'\033[1m'; C_OFF=$'\033[0m'
fail=0; n=0
psqlc() {  # PSQL_LOCAL=1 : psql local (tests sans Docker) ; sinon, dans le conteneur postgres
  if [ -n "${PSQL_LOCAL:-}" ]; then psql -d market -v ON_ERROR_STOP=1 "$@"
  else docker compose exec -T postgres psql -U postgres -d market -v ON_ERROR_STOP=1 "$@"; fi
}
show() { echo "${C_DIM}\$ psql market -Atc \"$1\"${C_OFF}"; }
ok()   { n=$((n+1)); echo "  ${C_OK}OK${C_OFF}   $1"; }
ko()   { n=$((n+1)); fail=1; echo "  ${C_KO}KO${C_OFF}   $1"; }

zero() {  # zero "libellé" "SQL" : le résultat doit être 0
  show "$2"; v=$(psqlc -Atc "$2" 2>&1 | tail -1)
  if [ "$v" = "0" ]; then ok "$1 (résultat : 0)"; else ko "$1 (résultat : $v, attendu 0)"; fi
}
positive() {  # positive "libellé" "SQL" : le résultat doit être > 0
  show "$2"; v=$(psqlc -Atc "$2" 2>&1 | tail -1)
  if [[ "$v" =~ ^[0-9]+$ ]] && [ "$v" -gt 0 ]; then ok "$1 ($v lignes)"; else ko "$1 (résultat : $v, attendu > 0)"; fi
}
denied() {  # denied "libellé" rôle "SQL" : la requête doit être refusée par PostgreSQL
  show "SET ROLE $2; $3"; out=$(psqlc -Atc "SET ROLE $2; $3" 2>&1 || true)
  if echo "$out" | grep -qi "permission denied"; then ok "$1 (refusé : permission denied)"; else ko "$1 (non refusé : $(echo "$out" | tail -1))"; fi
}
allowed() {  # allowed "libellé" rôle "SQL" : la requête doit réussir et renvoyer > 0
  show "SET ROLE $2; $3"; v=$(psqlc -Atc "SET ROLE $2; $3" 2>&1 | tail -1)
  if [[ "$v" =~ ^[0-9]+$ ]] && [ "$v" -gt 0 ]; then ok "$1 ($v lignes)"; else ko "$1 (résultat : $v, attendu > 0)"; fi
}

if ! psqlc -Atc "select 1" >/dev/null 2>&1; then echo "${C_KO}Base inaccessible : lance d'abord « make up ».${C_OFF}"; exit 1; fi

echo "${C_B}== A. Jointures avec clé étrangère (dans un service) : lignes orphelines ==${C_OFF}"
zero "commandes -> clients"           'select count(*) from orders.orders o left join orders.customers c on c.id=o.customer_id where c.id is null'
zero "lignes -> commandes"            'select count(*) from orders.order_lines l left join orders.orders o on o.id=l.order_id and o.created_at=l.order_created_at where o.id is null'
zero "stock -> entrepôts"             'select count(*) from inventory.stock s left join inventory.warehouses w on w.id=s.warehouse_id where w.id is null'
zero "réservations -> stock"          'select count(*) from inventory.reservations r left join inventory.stock s on s.product_id=r.product_id and s.warehouse_id=r.warehouse_id where s.product_id is null'

echo; echo "${C_B}== B. Jointures logiques entre services (aucune clé étrangère) ==${C_OFF}"
zero "paiements -> commandes"         'select count(*) from payments.payments p left join orders.orders o on o.id=p.order_id where o.id is null'
zero "réservations -> commandes"      'select count(*) from inventory.reservations r left join orders.orders o on o.id=r.order_id where o.id is null'
zero "lignes de commande -> produits du stock" 'select count(*) from (select distinct product_id from orders.order_lines) l left join (select distinct product_id from inventory.stock) s using (product_id) where s.product_id is null'
zero "commande payée/préparée/livrée -> paiement approuvé" "select count(*) from orders.orders o left join payments.payments p on p.order_id=o.id and p.status='approved' where o.status in ('paid','preparing','delivered') and p.id is null and o.updated_at < now() - interval '2 minutes'"
zero "montant du paiement = total de la commande" "select count(*) from payments.payments p join orders.orders o on o.id=p.order_id where p.status='approved' and p.amount_cents <> o.total_cents"
zero "total de la commande = somme de ses lignes" 'select count(*) from orders.orders o join (select order_id, sum(quantity*unit_price_cents) as t from orders.order_lines group by 1) l on l.order_id=o.id where l.t <> o.total_cents'

echo; echo "${C_B}== C. Jointures qui doivent renvoyer des lignes ==${C_OFF}"
positive "commandes x lignes"         'select count(*) from orders.orders o join orders.order_lines l on l.order_id=o.id and l.order_created_at=o.created_at'
positive "commandes x paiements"      'select count(*) from orders.orders o join payments.payments p on p.order_id=o.id'
positive "stock x entrepôts"          'select count(*) from inventory.stock s join inventory.warehouses w on w.id=s.warehouse_id'
positive "ventes payées x stock (3 schémas)" "select count(*) from (select l.product_id, sum(l.quantity) as vendu from orders.order_lines l join orders.orders o on o.id=l.order_id join payments.payments p on p.order_id=o.id where p.status='approved' group by 1) v join (select product_id, sum(quantity) as en_stock from inventory.stock group by 1) s using (product_id)"

echo; echo "${C_B}== D. Isolation : un service ne peut pas joindre le schéma d'un autre ==${C_OFF}"
denied  "orders_svc ne lit pas payments"        orders_svc    'select count(*) from payments.payments'
denied  "payments_svc ne lit pas orders"        payments_svc  'select count(*) from orders.orders'
denied  "inventory_svc ne lit pas orders"       inventory_svc 'select count(*) from orders.order_lines'
denied  "dashboard_svc ne lit pas orders"       dashboard_svc 'select count(*) from orders.orders'
allowed "lake_reader peut joindre orders x inventory" lake_reader 'select count(*) from orders.order_lines l join inventory.stock s on s.product_id=l.product_id'
denied  "lake_reader est en lecture seule"      lake_reader   'delete from orders.customers where false'

echo; if [ $fail = 0 ]; then echo "${C_OK}${C_B}RÉSULTAT : $n vérifications, tout est OK${C_OFF}"; else echo "${C_KO}${C_B}RÉSULTAT : au moins une jointure est KO (sur $n vérifications)${C_OFF}"; fi
exit $fail
