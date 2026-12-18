#!/bin/bash
# SCÉNARIO AUTHENTIFICATION : sans jeton, jeton faux, jeton falsifié, jeton expiré, mauvais mot de passe, rafraîchissement.
. "$(dirname "$0")/lib.sh"
isolate
title "Authentification (JWT)" "sans jeton, jeton inventé, jeton falsifié, jeton expiré, mauvais mot de passe, rafraîchissement" "401 partout, jeton valable 900 s, refresh 200, un refresh token n'ouvre pas l'API"
echo; echo "1) Connexion valide"
call POST /v1/auth/login "" "{\"email\":\"customer@market.test\",\"password\":\"$DEMO_USER_PASSWORD\"}"
expect "connexion acceptée" "$CODE" 200
TOKEN=$(jget 'd["access_token"]'); REFRESH=$(jget 'd["refresh_token"]')
expect "durée du jeton = 900 s (15 min)" "$(jget 'd["expires_in"]')" 900
echo; echo "2) Mauvais mot de passe"
call POST /v1/auth/login "" '{"email":"customer@market.test","password":"mauvais"}'
expect "refusé" "$CODE" 401
echo; echo "3) Sans jeton sur une route protégée"
call GET /v1/orders
expect "401 sans jeton" "$CODE" 401
echo; echo "4) Jeton inventé"
call GET /v1/orders "n.importe.quoi"
expect "401 jeton inventé" "$CODE" 401
echo; echo "5) Vrai jeton dont la signature est modifiée"
BAD="${TOKEN%?}X"
call GET /v1/orders "$BAD"
expect "401 jeton falsifié" "$CODE" 401
echo; echo "6) Jeton signé avec le bon secret mais EXPIRÉ (créé ici avec exp dans le passé)"
EXPIRED=$(python3 - <<PY
import hmac,hashlib,base64,json,time,os
b=lambda d: base64.urlsafe_b64encode(d).rstrip(b'=').decode()
h=b(json.dumps({"alg":"HS256","typ":"JWT"}).encode()); p=b(json.dumps({"sub":"customer@market.test","roles":["customer"],"typ":"access","iss":"market-auth","iat":int(time.time())-3600,"exp":int(time.time())-60}).encode())
s=b(hmac.new(os.environ["JWT_SECRET"].encode(),f"{h}.{p}".encode(),hashlib.sha256).digest()); print(f"{h}.{p}.{s}")
PY
)
call GET /v1/orders "$EXPIRED"
expect "401 jeton expiré" "$CODE" 401
echo; echo "7) Rafraîchissement avec le refresh token"
call POST /v1/auth/refresh "" "{\"refresh_token\":\"$REFRESH\"}"
expect "nouveau jeton délivré" "$CODE" 200
echo; echo "8) Un refresh token n'est pas un jeton d'accès"
call GET /v1/orders "$REFRESH"
expect "refresh token refusé comme jeton d'accès" "$CODE" 401
finish
