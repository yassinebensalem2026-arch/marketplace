#!/bin/bash
# PARCOURS DE SOUTENANCE : lance les démos importantes l'une après l'autre, avec une explication avant chacune.
# Entrée = lancer l'étape, s = sauter, q = quitter. Chaque étape repart d'un état propre (elle ne dépend pas de la précédente).
cd "$(dirname "$0")/.."
B=$'\033[1m'; D=$'\033[2m'; O=$'\033[0m'
STEPS=(
"1/6|Bases de données|explain|Index et partitions : la même requête passe de 2,4 ms à 0,12 ms.|~10 s"
"2/6|API : les 8 scénarios|scenarios|Limiteur de débit, authentification, rôles, accueil public, idempotence, saga, concurrence, parcours boutique.|~4 min"
"3/6|Panne du Paiement|demo-payment|Le Paiement est lent et instable : le disjoncteur protège le reste, la panne se voit dans Observabilité et Grafana.|~1 min"
"4/6|Panne de Kafka|demo-kafka-down|Kafka est arrêté : les commandes continuent, les événements attendent dans l'outbox, tout est publié au retour.|~2 min"
"5/6|Alerte de rupture|demo-stockout|Un produit presque vide est commandé en rafale : Spark lève l'alerte (onglet Logistique).|~2 min"
"6/6|Crash de Spark|demo-crash|Spark est tué en plein travail : il reprend au checkpoint, sans perte ni doublon.|~2 min"
)
echo "${B}PARCOURS DE SOUTENANCE${O}  (Entrée = lancer, s = sauter, q = quitter)"
RES=()
for st in "${STEPS[@]}"; do
  IFS='|' read -r NUM TITLE TARGET WHAT DUR <<< "$st"
  echo; echo "${B}═══ Étape $NUM : $TITLE ═══${O}"
  echo "$WHAT"; echo "${D}Commande : make $TARGET   (durée $DUR)${O}"
  read -r -p "> " ANS
  case "$ANS" in
    q|Q) echo "Parcours interrompu."; break ;;
    s|S) RES+=("SAUTÉ  $TITLE"); continue ;;
  esac
  if make "$TARGET"; then RES+=("OK     $TITLE"); else RES+=("ÉCHEC  $TITLE"); fi
done
echo; echo "${B}══════════ RÉCAPITULATIF ══════════${O}"; printf '%s\n' "${RES[@]}"
