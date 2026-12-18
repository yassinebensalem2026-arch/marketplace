#!/bin/bash
# DÉMO PANNE DU SERVICE STOCK : on arrête le service, les commandes échouent proprement, le disjoncteur s'ouvre, on relance, tout revient.
. "$(dirname "$0")/lib.sh"
intro "DÉMO : PANNE DU SERVICE STOCK" \
  "Situation : le service Stock s'arrête pendant que des clients commandent." \
  "Ce qui va se passer : 8 commandes échouent proprement (503), puis le disjoncteur s'ouvre et les réponses deviennent immédiates ; Entrée relance le service." \
  "À regarder : Grafana > Market — vue plateforme > « Services joignables (up) » et « Disjoncteurs » ; Prometheus (localhost:9090) > Alerts > ServiceDown."
isolate
cd "$ROOT"
trap 'docker compose start inventory-service >/dev/null 2>&1 || true' EXIT      # le service Stock est toujours relancé en sortant
SVC=$(svc_token)
echo ">>> docker compose stop inventory-service"; docker compose stop inventory-service
echo "Commandes pendant la panne (503 attendus, puis réponse immédiate quand le disjoncteur s'ouvre) :"
for i in $(seq 1 8); do order "$SVC" 1 1; done; echo
echo "Regardez : Observabilité (Stock arrêté, disjoncteur Commandes → Stock ouvert), Grafana :3000, alerte ServiceDown dans Prometheus :9090."
read -r -p "Entrée pour relancer le service Stock... " _
docker compose start inventory-service
echo "Attente de la fermeture du disjoncteur (≈ 30 s), puis les commandes repassent :"; sleep 30
for i in 1 2 3; do order "$SVC" 1 1; done; echo
