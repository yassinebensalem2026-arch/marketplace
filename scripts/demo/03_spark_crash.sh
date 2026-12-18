#!/bin/bash
# DÉMO CRASH SPARK : le script lance lui-même le trafic, tue brutalement le job de streaming, Docker le relance, il reprend au checkpoint ;
# on vérifie zéro perte / zéro doublon, puis le trafic (simulateur) est arrêté à la fin, même en cas d'erreur.
. "$(dirname "$0")/lib.sh"
intro "DÉMO : CRASH DE SPARK" \
  "Situation : le traitement temps réel (Spark) plante en plein travail." \
  "Ce qui va se passer : le trafic démarre, Spark est tué, 30 commandes arrivent pendant la panne, puis Spark est relancé et reprend au checkpoint." \
  "À regarder : Grafana > Market — Kafka > « Consommateurs Spark actifs » (0 puis 1) et « Spark : messages lus par seconde » ; le retard est aussi écrit dans le terminal."
isolate
cd "$ROOT"
sql() { docker compose exec -T postgres psql -U postgres -d market -Atc "$1"; }
backlog() {  # retard de lecture de Spark (messages en attente dans Kafka), lu dans Prometheus avec la même formule que Grafana
  curl -fsS -G "http://localhost:9090/api/v1/query" --data-urlencode \
    'query=sum(clamp_min(sum by (topic) (kafka_topic_partition_current_offset{topic!~"__.*"}) - on(topic) max by (topic) (last_over_time(spark_stream_processed_offset[1h])), 0)) or vector(0)' 2>/dev/null \
    | python3 -c 'import sys,json; r=json.load(sys.stdin)["data"]["result"]; print(int(float(r[0]["value"][1])) if r else 0)' 2>/dev/null || echo "?"
}
stop_traffic() { echo ">>> arrêt du simulateur de trafic"; docker compose --profile demo rm -sf simulator >/dev/null 2>&1 || true; }
trap stop_traffic EXIT

echo ">>> 1) Démarrage du trafic (simulateur), pendant 15 s"
docker compose --profile demo rm -sf simulator >/dev/null 2>&1 || true
docker compose --profile demo up -d --build simulator >/dev/null
sleep 15
echo "Avant : alertes=$(sql 'select count(*) from analytics.alerts') fenêtres=$(sql 'select count(*) from analytics.kpi_window')   retard Spark=$(backlog) messages"

echo ">>> 2) kill -9 du conteneur spark-streaming"
docker compose kill -s SIGKILL spark-streaming
T0=$(date +%s); SVC=$(svc_token)
echo "Rafale de 30 commandes pendant la panne (Kafka les reçoit, Spark ne lit plus) :"
for i in $(seq 1 30); do order "$SVC" $((RANDOM % 12 + 1)) 1; done; echo
LEFT=$(( 15 - ($(date +%s) - T0) )); [ "$LEFT" -gt 0 ] && sleep "$LEFT"      # la panne dure 15 s en tout
echo "Pendant la panne : retard Spark = $(backlog) messages  (visible dans Grafana : tableau « Market — Kafka »)"

echo ">>> 3) Relance de Spark (reprise au checkpoint)"
docker compose up -d spark-streaming   # au besoin (restart: on-failure ne relance pas un kill manuel)
echo "Attente 60 s..."; sleep 60
echo "Après reprise : retard Spark = $(backlog) messages  (doit être revenu proche de 0)"

echo ">>> 4) Vérification zéro perte / zéro doublon"
"$ROOT/scripts/demo/check_consistency.sh"
