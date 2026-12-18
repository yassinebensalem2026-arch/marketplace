"""Briques communes : session Spark (Delta + S3A/MinIO), accès PostgreSQL, export de métriques Prometheus."""
import json
import logging
import os
import threading
import time
from datetime import datetime

import psycopg
from prometheus_client import Gauge, start_http_server
from pyspark.sql import SparkSession

log = logging.getLogger("lakehouse")

BOOTSTRAP = lambda: os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")             # noqa: E731
ZONES = ("raw", "staging", "curated", "consumption")
QUARANTINE_BUCKET = "quarantine"


def zone_path(zone: str, dataset: str) -> str:
    return f"s3a://{zone}/{dataset}"


def build_spark(app_name: str, delta: bool = True) -> SparkSession:
    """Session Spark locale (driver unique) configurée pour Delta Lake et MinIO. `delta=False` : tests unitaires sans jars."""
    b = (SparkSession.builder.appName(app_name).master(os.environ.get("SPARK_MASTER", "local[2]"))
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4"))
         .config("spark.sql.streaming.noDataProgressEventInterval", "5000")
         .config("spark.ui.enabled", os.environ.get("SPARK_UI_ENABLED", "true")).config("spark.ui.port", os.environ.get("SPARK_UI_PORT", "4040")))
    if delta:
        b = (b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("MINIO_ENDPOINT", "http://minio:9000"))
             .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
             .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
             .config("spark.hadoop.fs.s3a.path.style.access", "true").config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
             .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def pg_dsn(role_env: str = "PG_SPARK_DSN") -> str:
    return os.environ[role_env]


def pg_connect(role_env: str = "PG_SPARK_DSN"):
    return psycopg.connect(pg_dsn(role_env), autocommit=True)


def jdbc_options(table_or_query: str) -> dict:
    return {"url": os.environ["JDBC_URL"], "dbtable": table_or_query, "user": os.environ["JDBC_USER"], "password": os.environ["JDBC_PASSWORD"],
            "driver": "org.postgresql.Driver", "fetchsize": "5000"}


# ------------------------------------------------------------------ métriques de streaming
G = {
    "input": Gauge("spark_stream_input_rows_per_second", "Messages lus par seconde", ["query"]),
    "processed": Gauge("spark_stream_processed_rows_per_second", "Messages traités par seconde", ["query"]),
    "batch_ms": Gauge("spark_stream_batch_duration_ms", "Durée du dernier micro-batch", ["query"]),
    "lag": Gauge("spark_stream_lag_messages", "Retard de lecture Kafka (messages)", ["query"]),
    "last_batch": Gauge("spark_stream_last_batch_timestamp_seconds", "Horodatage du dernier micro-batch", ["query"]),
    "state_rows": Gauge("spark_stream_state_rows", "Lignes d'état en mémoire", ["query"]),
    "active": Gauge("spark_stream_active_queries", "Requêtes de streaming actives"),
    # position de lecture de Spark par topic : Grafana la compare aux offsets Kafka pour calculer le vrai retard,
    # même quand Spark est arrêté (Prometheus garde la dernière valeur connue avec last_over_time)
    "processed_offset": Gauge("spark_stream_processed_offset", "Offset Kafka traité par Spark (somme des partitions)", ["query", "topic"]),
}


def _lag(progress: dict) -> int:
    total = 0
    for src in progress.get("sources", []):
        end, latest = src.get("endOffset"), src.get("latestOffset")
        if not isinstance(end, dict) or not isinstance(latest, dict):
            continue
        for topic, parts in latest.items():
            for part, off in parts.items():
                total += max(0, int(off) - int((end.get(topic) or {}).get(part, off)))
    return total


def processed_offsets(progress: dict) -> dict[str, int]:
    """Somme, par topic, des offsets de fin du dernier micro-batch (= ce que Spark a déjà lu)."""
    out: dict[str, int] = {}
    for src in progress.get("sources", []):
        end = src.get("endOffset")
        if isinstance(end, dict):
            for topic, parts in end.items():
                out[topic] = out.get(topic, 0) + sum(int(o) for o in parts.values())
    return out


def publish_progress(name: str, p: dict) -> None:
    for topic, off in processed_offsets(p).items():
        G["processed_offset"].labels(name, topic).set(off)
    G["input"].labels(name).set(p.get("inputRowsPerSecond") or 0)
    G["processed"].labels(name).set(p.get("processedRowsPerSecond") or 0)
    G["batch_ms"].labels(name).set((p.get("durationMs") or {}).get("triggerExecution", 0))
    G["lag"].labels(name).set(_lag(p))
    G["state_rows"].labels(name).set(sum(o.get("numRowsTotal", 0) for o in p.get("stateOperators", [])))
    ts = p.get("timestamp")
    if ts:
        G["last_batch"].labels(name).set(datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp())


def start_monitoring(spark: SparkSession, port: int = 9108, interval: float = 5.0) -> None:
    """Serveur /metrics + fil qui lit `lastProgress` de chaque requête : débit, lag, durée, état."""
    start_http_server(port)

    def loop():
        while True:
            try:
                active = spark.streams.active
                G["active"].set(len(active))
                for q in active:
                    if q.lastProgress:
                        publish_progress(q.name, q.lastProgress)
            except Exception as exc:  # pragma: no cover
                log.warning("monitoring_error %s", exc)
            time.sleep(interval)

    threading.Thread(target=loop, daemon=True, name="stream-monitor").start()
    log.info("metrics_started port=%s", port)


def jlog(event: str, **fields) -> None:
    print(json.dumps({"ts": datetime.utcnow().isoformat(timespec="seconds") + "Z", "service": "spark", "msg": event, **fields}, default=str), flush=True)
