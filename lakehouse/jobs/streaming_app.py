"""Volet 4 — Spark Structured Streaming : Kafka -> KPIs fenêtrés, alertes, lac (zone raw).

Cinq requêtes indépendantes (chacune a SON checkpoint, donc reprend là où elle s'est arrêtée) :

  lake_raw       market.*                  -> Delta s3a://raw/kafka_events          (append, idempotent par batch)
  kpis           market.orders             -> fenêtre 1 min (watermark 2 min)       -> analytics.kpi_window + alerte paiements
  clicks         market.clickstream        -> fenêtre 1 min                         -> analytics.kpi_window (trafic)
  velocity       market.stock              -> fenêtre glissante 5 min / 30 s        -> analytics.product_velocity + ALERTE RUPTURE
  warehouse_fill market.stock              -> fenêtre 1 min                         -> analytics.warehouse_fill + alerte saturation > 90 %

Garantie : checkpoints (offsets + état) + écritures idempotentes (UPSERT / dedupe_key / txnVersion Delta) = exactly-once effectif.
"""
import json
import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import alerts as A
from . import sinks, transforms as T
from .common import BOOTSTRAP, build_spark, jlog, pg_connect, start_monitoring, zone_path

CHECKPOINTS = lambda: os.environ.get("CHECKPOINT_DIR", "/checkpoints")          # noqa: E731  (volume Docker : survit au crash du conteneur)
WATERMARK = lambda: os.environ.get("STREAM_WATERMARK", "2 minutes")             # noqa: E731  retard maximum accepté pour un événement
TRIGGER_S = lambda: int(os.environ.get("STREAM_TRIGGER_S", "5"))                # noqa: E731
MAX_OFFSETS = lambda: os.environ.get("STREAM_MAX_OFFSETS_PER_TRIGGER", "5000")  # noqa: E731
LOW_STOCK = lambda: int(os.environ.get("ALERT_LOW_STOCK_UNITS", "10"))          # noqa: E731
ETA_MIN = lambda: float(os.environ.get("ALERT_STOCKOUT_ETA_MIN", "30"))         # noqa: E731
SATURATION = lambda: float(os.environ.get("ALERT_WAREHOUSE_PCT", "90"))         # noqa: E731
TOPIC_ALERTS = "market.alerts"
TOPICS = ["market.orders", "market.stock", "market.deliveries", "market.clickstream"]


# ---------------------------------------------------------------------------- sources
def kafka_source(spark: SparkSession, topics: list[str]) -> DataFrame:
    return (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP()).option("subscribe", ",".join(topics))
            .option("startingOffsets", "earliest").option("failOnDataLoss", "false").option("maxOffsetsPerTrigger", MAX_OFFSETS()).load()
            .select(F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"), "topic", "partition", "offset", "timestamp"))


# ---------------------------------------------------------------------------- publication des alertes
_producer = None


def publish_alerts(new_alerts: list) -> None:
    """Les alertes nouvelles sont aussi publiées sur Kafka (market.alerts) pour les outils d'alerte aval. Échec non bloquant."""
    global _producer
    if not new_alerts or not os.environ.get("KAFKA_BOOTSTRAP"):
        return
    try:
        if _producer is None:
            from confluent_kafka import Producer
            _producer = Producer({"bootstrap.servers": BOOTSTRAP(), "enable.idempotence": True, "client.id": "spark-streaming-alerts"})
        for a in new_alerts:
            _producer.produce(TOPIC_ALERTS, key=a.dedupe_key.encode(), value=json.dumps({
                "alert_type": a.alert_type, "severity": a.severity, "entity_id": a.entity_id, "title": a.title,
                "event_time": a.event_time.isoformat(), "details": a.details}, default=str).encode())
        _producer.flush(5)
    except Exception as exc:
        jlog("alert_publish_failed", error=str(exc))


# ---------------------------------------------------------------------------- handlers de micro-batch (rejouables sans effet de bord)
def handle_raw(df: DataFrame, batch_id: int) -> None:
    (df.withColumn("ingest_date", F.to_date("timestamp"))
       .write.format("delta").mode("append").partitionBy("topic", "ingest_date")
       .option("txnAppId", "raw_kafka_events").option("txnVersion", batch_id)         # rejouer le même batch n'écrit RIEN de plus
       .save(zone_path("raw", "kafka_events")))


def handle_kpis(df: DataFrame, batch_id: int) -> None:
    rows = sinks.rows_of(df)
    if not rows:
        return
    with pg_connect() as conn:
        sinks.upsert_kpis(conn, rows)
        new = sinks.insert_alerts(conn, A.payment_failure_alerts(rows))
    publish_alerts(new)
    jlog("batch_done", query="kpis", batch=batch_id, windows=len(rows), new_alerts=len(new))


def handle_clicks(df: DataFrame, batch_id: int) -> None:
    rows = sinks.rows_of(df)
    if rows:
        with pg_connect() as conn:
            sinks.upsert_clicks(conn, rows)


def handle_velocity(df: DataFrame, batch_id: int) -> None:
    rows = sinks.rows_of(df)
    if not rows:
        return
    latest = sinks.latest_velocity(rows)
    with pg_connect() as conn:
        sinks.upsert_velocity(conn, latest)
        new = sinks.insert_alerts(conn, A.stock_alerts(latest, low_quantity=LOW_STOCK(), eta_minutes=ETA_MIN()))
    publish_alerts(new)
    if new:
        jlog("stock_alert", batch=batch_id, alerts=[a.title for a in new])


def handle_fill(df: DataFrame, batch_id: int) -> None:
    rows = sinks.rows_of(df)
    if not rows:
        return
    latest = sinks.latest_by_warehouse(rows)
    with pg_connect() as conn:
        sinks.upsert_warehouse_fill(conn, latest)
        new = sinks.insert_alerts(conn, A.saturation_alerts(latest, SATURATION()))
    publish_alerts(new)


# ---------------------------------------------------------------------------- définition des flux (testables : la source est injectée)
def kpi_stream(src: DataFrame) -> DataFrame:
    orders = T.order_events(T.parse_envelope(src)).withWatermark("event_time", WATERMARK())
    return T.kpi_windows(orders)


def click_stream(src: DataFrame) -> DataFrame:
    clicks = T.click_events(T.parse_envelope(src)).withWatermark("event_time", WATERMARK())
    return T.click_windows(clicks)


def velocity_stream(src: DataFrame) -> DataFrame:
    stock = T.stock_events(T.parse_envelope(src)).withWatermark("event_time", "1 minute")
    return T.product_velocity(stock)


def fill_stream(src: DataFrame) -> DataFrame:
    stock = T.stock_events(T.parse_envelope(src)).withWatermark("event_time", "1 minute")
    return T.warehouse_fill(stock)


def start(name: str, df: DataFrame, handler, mode: str = "update", checkpoint_root: str | None = None):
    return (df.writeStream.queryName(name).outputMode(mode).foreachBatch(handler)
            .option("checkpointLocation", f"{checkpoint_root or CHECKPOINTS()}/{name}")
            .trigger(processingTime=f"{TRIGGER_S()} seconds").start())


def main() -> None:
    spark = build_spark("market-streaming")
    start_monitoring(spark, int(os.environ.get("METRICS_PORT", "9108")))
    src = lambda topics: kafka_source(spark, topics)        # noqa: E731
    start("lake_raw", src(TOPICS), handle_raw, mode="append")
    start("kpis", kpi_stream(src(["market.orders"])), handle_kpis)
    start("clicks", click_stream(src(["market.clickstream"])), handle_clicks)
    start("velocity", velocity_stream(src(["market.stock"])), handle_velocity)
    start("warehouse_fill", fill_stream(src(["market.stock"])), handle_fill)
    jlog("streaming_started", topics=TOPICS, watermark=WATERMARK(), checkpoints=CHECKPOINTS())
    spark.streams.awaitAnyTermination()      # une requête en échec arrête le process : Docker redémarre, les checkpoints reprennent


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:                 # noqa: BLE001
        jlog("streaming_crashed", error=str(exc))
        sys.exit(1)
