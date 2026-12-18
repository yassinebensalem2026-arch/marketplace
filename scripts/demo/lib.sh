#!/bin/bash
# Fonctions communes aux scénarios de démonstration. Lit le fichier .env à la racine du dépôt.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
set -a; . "$ROOT/.env"; set +a
GW="${GW:-http://localhost:8080}"
login() {  # login <email> -> imprime le jeton
  curl -fsS -X POST "$GW/v1/auth/login" -H 'Content-Type: application/json' -d "{\"email\":\"$1\",\"password\":\"$DEMO_USER_PASSWORD\"}" | python3 -c 'import sys,json; print(json.load(sys.stdin)["access_token"])'
}
svc_token() {
  curl -fsS -X POST "$GW/v1/auth/service-token" -H 'Content-Type: application/json' -d "{\"client_id\":\"svc:simulator\",\"client_secret\":\"$SVC_SIMULATOR_SECRET\"}" | python3 -c 'import sys,json; print(json.load(sys.stdin)["access_token"])'
}
order() {  # order <token> <product_id> <qty>
  curl -sS -o /dev/null -w '%{http_code} ' -X POST "$GW/v1/orders" -H "Authorization: Bearer $1" -H 'Content-Type: application/json' -H "Idempotency-Key: $(python3 -c "import uuid;print(uuid.uuid4())")" \
    -d "{\"customer_id\":$((RANDOM % 200 + 1)),\"lines\":[{\"product_id\":$2,\"quantity\":$3}]}"
}

# ---------- aides pour les scénarios de test : affichent la commande exécutée, puis le résultat ----------
C_DIM=$'\033[2m'; C_OK=$'\033[32m'; C_KO=$'\033[31m'; C_B=$'\033[1m'; C_OFF=$'\033[0m'
FAILS=0; CODE=""; BODY=""
title() {  # title "nom" "ce que ça simule" "PASS si"  -> bandeau affiché au lancement de chaque scénario
  echo; echo "${C_B}══════════ SCÉNARIO : $1 ══════════${C_OFF}"
  [ -n "${2:-}" ] && echo "${C_B}Simule   :${C_OFF} $2"
  [ -n "${3:-}" ] && echo "${C_B}PASS si  :${C_OFF} $3"
  true
}
# call METHOD CHEMIN [JETON] [JSON] [en-tête...]  -> remplit $CODE et $BODY, et affiche la commande curl équivalente
call() {
  local m="$1" p="$2" tok="${3:-}" data="${4:-}"; shift $(( $# < 4 ? $# : 4 ))
  local f; f=$(mktemp); local args=(-sS -m 25 -o "$f" -w '%{http_code}' -X "$m" "$GW$p") shown="curl -s -X $m $GW$p"
  if [ -n "$tok" ]; then args+=(-H "Authorization: Bearer $tok"); shown+=" -H \"Authorization: Bearer \$TOKEN\""; fi
  if [ -n "$data" ]; then args+=(-H 'Content-Type: application/json' -d "$data"); shown+=" -H 'Content-Type: application/json' -d '$data'"; fi
  local h; for h in "$@"; do args+=(-H "$h"); shown+=" -H '$h'"; done
  echo "${C_DIM}\$ $shown${C_OFF}"
  CODE=$(curl "${args[@]}" 2>/dev/null || true); [ -n "$CODE" ] || CODE=000
  BODY=$(cat "$f"); rm -f "$f"
  echo "  -> HTTP $CODE  ${BODY:0:170}"
}
jget() { printf '%s' "$BODY" | python3 -c "import sys,json; d=json.load(sys.stdin); print($1)" 2>/dev/null || echo "?"; }
expect() {  # expect "libellé" obtenu attendu
  if [ "$2" = "$3" ]; then echo "${C_OK}PASS${C_OFF} $1 (obtenu : $2)"; else echo "${C_KO}FAIL${C_OFF} $1 (obtenu : $2, attendu : $3)"; FAILS=$((FAILS+1)); fi
}
expect_ge() {  # expect_ge "libellé" obtenu minimum
  if [ "$2" -ge "$3" ] 2>/dev/null; then echo "${C_OK}PASS${C_OFF} $1 (obtenu : $2, minimum $3)"; else echo "${C_KO}FAIL${C_OFF} $1 (obtenu : $2, minimum $3)"; FAILS=$((FAILS+1)); fi
}
finish() { echo; if [ "$FAILS" -eq 0 ]; then echo "${C_OK}${C_B}RÉSULTAT : tout est PASS${C_OFF}"; else echo "${C_KO}${C_B}RÉSULTAT : $FAILS échec(s)${C_OFF}"; fi; [ "$FAILS" -eq 0 ]; }
uuid() { python3 -c "import uuid;print(uuid.uuid4())"; }
stock_of() {  # stock_of PRODUIT JETON -> quantité totale (silencieux)
  curl -fsS "$GW/v1/inventory/$1" -H "Authorization: Bearer $2" | python3 -c 'import sys,json; print(json.load(sys.stdin)["quantity"])'
}

# ---------- isolation : chaque démo / scénario démarre d'un état propre connu et ne dépend jamais du précédent ----------
isolate() {
  echo "${C_DIM}[isolation] simulateur arrêté, panne Paiement retirée, services relancés, disjoncteurs refermés${C_OFF}"
  sleep 3                                                                   # laisse le limiteur de débit se relâcher (test précédent)
  ( cd "$ROOT" && docker compose --profile demo rm -sf simulator >/dev/null 2>&1; docker compose up -d >/dev/null 2>&1 ) || true
  local i adm svc code
  for i in $(seq 1 45); do curl -fsS -m 3 -o /dev/null "$GW/v1/public/products?limit=1" 2>/dev/null && break; sleep 2; done
  for i in 1 2 3 4 5; do adm=$(login admin@market.test 2>/dev/null) && break; sleep 2; done || true
  [ -n "${adm:-}" ] && curl -fsS -m 5 -X POST "$GW/v1/payments/chaos/config" -H "Authorization: Bearer $adm" -H 'Content-Type: application/json' \
      -d '{"latency_ms":0,"error_rate":0}' >/dev/null 2>&1 || true
  svc=$(svc_token 2>/dev/null) || true
  for i in $(seq 1 30); do                                                  # Stock joignable ?
    code=$(curl -s -m 3 -o /dev/null -w '%{http_code}' "$GW/v1/inventory/1" -H "Authorization: Bearer ${svc:-x}" 2>/dev/null || true)
    [ "$code" = "200" ] && break; sleep 2
  done
  for i in $(seq 1 8); do                                                   # une commande d'essai referme les disjoncteurs restés ouverts
    code=$(curl -s -m 25 -o /dev/null -w '%{http_code}' -X POST "$GW/v1/orders" -H "Authorization: Bearer ${svc:-x}" -H 'Content-Type: application/json' \
           -H "Idempotency-Key: $(uuid)" -d '{"customer_id":2,"lines":[{"product_id":12,"quantity":1}]}' 2>/dev/null || true)
    [ "$code" = "201" ] || [ "$code" = "200" ] && break; sleep 3
  done
  return 0
}

# Petit encadré affiché avant une démo : de quoi il s'agit, ce qui va se passer, ce qu'il faut regarder.
intro() {  # intro "TITRE" "ligne" "ligne" ...
  echo; echo "${C_B}══════ $1 ══════${C_OFF}"; shift
  local l; for l in "$@"; do echo "  $l"; done; echo
}
