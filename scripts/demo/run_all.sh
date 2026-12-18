#!/bin/bash
# Lance tous les scénarios de test un par un et affiche un récapitulatif. Chaque scénario reste lançable seul (make test-...).
cd "$(dirname "$0")"
declare -a NAMES=("10_ratelimit.sh:limiteur de débit" "11_auth.sh:authentification" "12_roles.sh:rôles (RBAC)" "13_public.sh:accueil public" "14_idempotency.sh:idempotence" "15_saga.sh:saga et compensation" "16_concurrency.sh:concurrence" "17_shop.sh:parcours boutique")
declare -a RES=()
for e in "${NAMES[@]}"; do
  f="${e%%:*}"; label="${e#*:}"
  if bash "./$f"; then RES+=("PASS  $label"); else RES+=("FAIL  $label"); fi
  sleep 3          # laisse le limiteur de débit se relâcher entre deux scénarios
done
echo; echo "================ RÉCAPITULATIF ================"; printf '%s\n' "${RES[@]}"
printf '%s\n' "${RES[@]}" | grep -q '^FAIL' && exit 1 || { echo "Tous les scénarios sont PASS."; exit 0; }
