#!/bin/bash
# SCÉNARIO LIMITEUR DE DÉBIT (nginx limit_req) : connexion 5 req/s, API 100 req/s. Au-delà : HTTP 429 ; après une pause : retour à la normale.
# Version simple : 3 étapes courtes, chaque étape dit en une phrase ce qu'il faut regarder.
. "$(dirname "$0")/lib.sh"
isolate
title "Limiteur de débit" "un client qui envoie trop de requêtes, trop vite" "des 429 apparaissent quand on va trop vite, puis tout redevient normal après une pause"
echo
echo "Règle du gateway : au-delà d'un certain débit, il répond 429 (« trop de requêtes ») sans déranger les services."
echo "  - connexion : 5 par seconde (+ 10 de rafale tolérée)"
echo "  - le reste de l'API : 100 par seconde (+ 50 de rafale tolérée)"

echo; echo "ÉTAPE 1 — 30 tentatives de connexion très rapides (mauvais mot de passe volontaire)"
echo "  À regarder : 401 = « passée, mais mot de passe faux » (normal) ; 429 = « arrêtée par le gateway »."
CODES=""
for i in $(seq 1 30); do
  c=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$GW/v1/auth/login" -H 'Content-Type: application/json' -d '{"email":"ratelimit@test.local","password":"x"}' || true)
  CODES="$CODES $c"
done
echo "  Réponses, dans l'ordre :$CODES"
N401=$(echo $CODES | tr ' ' '\n' | grep -c '^401$' || true); N429=$(echo $CODES | tr ' ' '\n' | grep -c '^429$' || true)
echo "  => $N401 passées (401), $N429 arrêtées (429)"
expect_ge "les premières tentatives passent (401)" "$N401" 1
expect_ge "les suivantes sont arrêtées (429)" "$N429" 1

echo; echo "ÉTAPE 2 — on attend 3 secondes, puis on se connecte normalement"
echo "  À regarder : la limite s'est relâchée, la connexion est de nouveau acceptée (200)."
sleep 3
call POST /v1/auth/login "" "{\"email\":\"customer@market.test\",\"password\":\"$DEMO_USER_PASSWORD\"}"
expect "connexion acceptée après la pause" "$CODE" 200

echo; echo "ÉTAPE 3 — 300 appels à la vitrine en même temps (50 à la fois)"
echo "  À regarder : au début tout passe (200), puis le gateway refuse l'excès (429)."
OUT=$(seq 1 300 | xargs -P 50 -I{} curl -s -o /dev/null -w '%{http_code}\n' "$GW/v1/public/products?limit=1" | sort | uniq -c)
N200=$(echo "$OUT" | awk '$2==200{print $1}'); N429=$(echo "$OUT" | awk '$2==429{print $1}')
echo "  => ${N200:-0} acceptées (200), ${N429:-0} refusées (429)"
expect_ge "l'excès est refusé (429)" "${N429:-0}" 1
echo "  Voici à quoi ressemble une réponse refusée :"
(seq 1 300 | xargs -P 50 -I{} curl -s -o /dev/null "$GW/v1/public/products?limit=1" >/dev/null 2>&1 &)
SAMPLE=""
for i in $(seq 1 30); do
  R=$(curl -s -w ' [HTTP %{http_code}]' "$GW/v1/public/products?limit=1" || true)
  case "$R" in *"[HTTP 429]") SAMPLE="$R"; break;; esac
done
echo "  ${SAMPLE:-(pas de 429 attrapé cette fois, voir les chiffres ci-dessus)}"
wait 2>/dev/null || true; sleep 3
echo "  Après 3 secondes de pause :"
call GET "/v1/public/products?limit=1" ""
expect "l'API répond de nouveau" "$CODE" 200
finish
