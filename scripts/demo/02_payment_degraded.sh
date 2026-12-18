#!/bin/bash
# DÉMO DÉGRADATION : le service Paiement devient lent et instable -> erreurs, disjoncteur Commandes -> Paiement qui s'ouvre, alerte Prometheus, onglet Observabilité "dégradé".
. "$(dirname "$0")/lib.sh"
[ "${1:-on}" = "off" ] || intro "DÉMO : PANNE DU PAIEMENT" \
  "Situation : le service Paiement devient lent (1,5 s) et refuse 7 appels sur 10, pendant 5 minutes." \
  "Ce qui va se passer : 25 commandes sont passées ; certaines réussissent (201), d'autres échouent proprement (503) et leur stock est rendu." \
  "À regarder : Grafana > Market — vue plateforme > « Disjoncteurs » (1 = ouvert) et « Taux d'erreurs 5xx » ; Console > Observabilité > Paiement « dégradé »."
isolate
ADMIN=$(login admin@market.test); SVC=$(svc_token)
MODE="${1:-on}"
if [ "$MODE" = "off" ]; then
  curl -fsS -X POST "$GW/v1/payments/chaos/config" -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' -d '{"latency_ms":0,"error_rate":0}'; echo; echo "Paiement rétabli."; exit 0
fi
curl -fsS -X POST "$GW/v1/payments/chaos/config" -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' -d '{"latency_ms":1500,"error_rate":0.7,"duration_s":300}'; echo
echo "Paiement dégradé (1,5 s de latence, 70 % d'erreurs) pendant 5 min, puis retour automatique à la normale. Commandes :"
for i in $(seq 1 25); do order "$SVC" $((RANDOM % 12 + 1)) 1; done; echo
echo "Regardez : Observabilité (service Paiement « dégradé », disjoncteur ouvert), Grafana :3000. Rétablir : $0 off"
