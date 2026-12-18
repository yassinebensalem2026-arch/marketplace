"""Volet 2 — Pipeline lakehouse en 4 zones (raw -> staging -> curated -> consumption) sur MinIO, format Delta Lake.

  raw          données TELLES QUE REÇUES, immuables (append). Flux Kafka (streaming_app) + extraits PostgreSQL/MongoDB (batch).
  staging      typées, dédoublonnées, DONNÉES PERSONNELLES PSEUDONYMISÉES (email -> code irréversible).
  curated      validées par des règles de qualité ; les lignes en erreur partent en QUARANTAINE avec la liste des règles violées.
  consumption  agrégats prêts pour la BI / le marketing / la logistique.

Un catalogue (analytics.dataset_catalog) recense, pour chaque jeu de données : origine, propriétaire, lignage, volumétrie, version Delta, score qualité.
"""
import os
import sys
import time
import uuid
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from . import transforms as T
from .common import QUARANTINE_BUCKET, build_spark, jlog, jdbc_options, pg_connect, zone_path
from .lake import DeltaStore

PAID_LIKE = ("paid", "preparing", "delivered")
STATUSES = ("pending", "paid", "preparing", "delivered", "payment_failed", "rejected")


class Lake:
    def __init__(self, spark: SparkSession, store, path_fn=None, now_fn=None):
        self.spark, self.store = spark, store
        self._path = path_fn or (lambda zone, name: zone_path(zone, name))
        self.now = now_fn or (lambda: datetime.now(timezone.utc))
        self.datasets: list[dict] = []          # métadonnées collectées pour le catalogue
        self.quality: list[dict] = []

    def path(self, zone: str, name: str) -> str:
        return self._path(zone, name)

    def has(self, zone: str, name: str) -> bool:
        return self.store.exists(self.path(zone, name))

    def read(self, zone: str, name: str) -> DataFrame:
        return self.store.read(self.path(zone, name))

    def register(self, zone: str, name: str, source: str, description: str, upstream: list[str], owner: str, quality_score: float | None = None) -> None:
        df = self.read(zone, name)
        self.datasets.append({
            "dataset": f"{zone}.{name}", "zone": zone, "format": "delta", "location": self.path(zone, name), "source": source, "owner": owner,
            "description": description, "row_count": df.count(), "delta_version": self.store.version(self.path(zone, name)),
            "columns": [{"name": f.name, "type": f.dataType.simpleString()} for f in df.schema.fields], "upstream": upstream,
            "quality_score": quality_score, "last_updated": self.now()})


def _utc(ts: datetime) -> str:
    """Les datetime renvoyés par PySpark sont naïfs (heure locale du driver) : on les normalise en UTC avant de les injecter dans le SQL."""
    return ts.astimezone(timezone.utc).isoformat()


# =============================================================================================== sources opérationnelles
class PgMongoSources:
    """Extraits JDBC (rôle lake_reader, lecture seule) et MongoDB. Incrémental par marque de progression pour les commandes."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def _jdbc(self, query: str) -> DataFrame:
        return self.spark.read.format("jdbc").options(**jdbc_options(f"({query}) AS q")).load()

    def customers(self): return self._jdbc("SELECT id, email, full_name, created_at FROM orders.customers")
    def warehouses(self): return self._jdbc("SELECT id, name, capacity_units FROM inventory.warehouses")
    def stock(self): return self._jdbc("SELECT product_id, warehouse_id, quantity, updated_at FROM inventory.stock")

    def orders(self, since):
        cond = f"WHERE updated_at > '{_utc(since)}'" if since else ""
        return self._jdbc(f"SELECT id, customer_id, status, total_cents, failure_reason, created_at, updated_at FROM orders.orders {cond}")

    def order_lines(self, since):
        cond = f"WHERE order_created_at > '{_utc(since)}'" if since else ""
        return self._jdbc(f"SELECT order_id, line_no, product_id, quantity, unit_price_cents, order_created_at FROM orders.order_lines {cond}")

    def catalog(self):
        from pymongo import MongoClient
        docs = list(MongoClient(os.environ["MONGO_URL"])["market"]["catalog"].find({}, {"_id": 0, "attributes": 0}))
        schema = "product_id long, name string, category string, price_cents long, currency string, status string, description string, created_at timestamp, updated_at timestamp"
        return self.spark.createDataFrame([{k: d.get(k) for k in ("product_id", "name", "category", "price_cents", "currency", "status", "description", "created_at", "updated_at")} for d in docs], schema)


# =============================================================================================== RAW
def ingest_raw_batch(lake: Lake, src, batch_id: str) -> None:
    """Extraits opérationnels -> zone raw, en ajout seul. Chaque ligne est horodatée (_ingest_ts) et rattachée à son lot (_batch_id)."""
    stamp = lambda df: df.withColumn("_ingest_ts", F.lit(lake.now())).withColumn("_batch_id", F.lit(batch_id))     # noqa: E731
    for name, df in (("customers", src.customers()), ("warehouses", src.warehouses()), ("stock", src.stock())):
        lake.store.append(stamp(df), lake.path("raw", f"pg_{name}"))

    def high_water(name: str, col: str):
        return lake.read("raw", name).agg(F.max(col)).first()[0] if lake.has("raw", name) else None

    orders = src.orders(high_water("pg_orders", "updated_at"))
    if not orders.isEmpty():
        lake.store.append(stamp(orders), lake.path("raw", "pg_orders"))
    lines = src.order_lines(high_water("pg_order_lines", "order_created_at"))
    if not lines.isEmpty():
        lake.store.append(stamp(lines), lake.path("raw", "pg_order_lines"))
    catalog = src.catalog()
    if not catalog.isEmpty():
        newest = catalog.agg(F.max("updated_at")).first()[0]
        known = high_water("mongo_catalog", "updated_at")
        if known is None or (newest and newest > known):
            lake.store.append(stamp(catalog), lake.path("raw", "mongo_catalog"))


# =============================================================================================== STAGING
def _latest(df: DataFrame, key: list[str], order_col: str) -> DataFrame:
    w = Window.partitionBy(*key).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def build_staging(lake: Lake, salt: str) -> None:
    s = lambda name: lake.path("staging", name)       # noqa: E731
    if lake.has("raw", "kafka_events"):               # flux Kafka écrit par streaming_app ; fenêtre de reprise de 2 jours, MERGE dédoublonne sur event_id
        raw = lake.read("raw", "kafka_events").filter(F.col("ingest_date") >= F.date_sub(F.current_date(), 2))
        parsed = T.parse_envelope(raw)
        for name, fn in (("order_events", T.order_events), ("stock_events", T.stock_events), ("delivery_events", T.delivery_events), ("clickstream", T.click_events)):
            df = fn(parsed).filter(F.col("event_id").isNotNull())
            if not df.isEmpty():
                lake.store.upsert(df, s(name), ["event_id"])
    if lake.has("raw", "pg_customers"):
        latest = _latest(lake.read("raw", "pg_customers"), ["id"], "_ingest_ts")
        lake.store.overwrite(T.pseudonymize_customers(latest, salt), s("customers"))           # PII : plus d'email ni de nom dès cette zone
    if lake.has("raw", "pg_orders"):
        o = _latest(lake.read("raw", "pg_orders"), ["id"], "updated_at").drop("_ingest_ts", "_batch_id")
        lake.store.upsert(o, s("orders"), ["id"])
    if lake.has("raw", "pg_order_lines"):
        lake.store.upsert(lake.read("raw", "pg_order_lines").drop("_ingest_ts", "_batch_id"), s("order_lines"), ["order_id", "line_no"])
    if lake.has("raw", "pg_warehouses"):
        lake.store.overwrite(_latest(lake.read("raw", "pg_warehouses"), ["id"], "_ingest_ts").drop("_ingest_ts", "_batch_id"), s("warehouses"))
    if lake.has("raw", "pg_stock"):
        lake.store.overwrite(_latest(lake.read("raw", "pg_stock"), ["product_id", "warehouse_id"], "_ingest_ts").drop("_ingest_ts", "_batch_id"), s("stock_levels"))
    if lake.has("raw", "mongo_catalog"):
        lake.store.upsert(_latest(lake.read("raw", "mongo_catalog"), ["product_id"], "updated_at").drop("_ingest_ts", "_batch_id"), s("catalog"), ["product_id"])


STAGING_META = {
    "order_events": ("raw.kafka_events", "Événements de commande (Kafka), typés et dédoublonnés", ["raw.kafka_events"]),
    "stock_events": ("raw.kafka_events", "Mouvements de stock (Kafka)", ["raw.kafka_events"]),
    "delivery_events": ("raw.kafka_events", "Changements de statut de livraison (Kafka)", ["raw.kafka_events"]),
    "clickstream": ("raw.kafka_events", "Clics et recherches des visiteurs (Kafka)", ["raw.kafka_events"]),
    "customers": ("raw.pg_customers", "Clients PSEUDONYMISÉS : email remplacé par un code SHA-256 salé, nom supprimé", ["raw.pg_customers"]),
    "orders": ("raw.pg_orders", "Commandes PostgreSQL, dernière version de chaque commande", ["raw.pg_orders"]),
    "order_lines": ("raw.pg_order_lines", "Lignes de commande PostgreSQL", ["raw.pg_order_lines"]),
    "warehouses": ("raw.pg_warehouses", "Entrepôts et capacités", ["raw.pg_warehouses"]),
    "stock_levels": ("raw.pg_stock", "Dernier instantané du stock par produit et entrepôt", ["raw.pg_stock"]),
    "catalog": ("raw.mongo_catalog", "Catalogue produits (MongoDB), dernière version", ["raw.mongo_catalog"]),
}
RAW_META = {
    "kafka_events": ("Kafka (market.*)", "Tous les événements Kafka tels que reçus (clé, valeur JSON, offset), partitionnés par topic et date", []),
    "pg_customers": ("PostgreSQL orders.customers", "Instantanés des clients (contient des données personnelles : accès restreint)", []),
    "pg_orders": ("PostgreSQL orders.orders", "Commandes modifiées depuis le dernier lot (incrémental)", []),
    "pg_order_lines": ("PostgreSQL orders.order_lines", "Lignes de commande (incrémental)", []),
    "pg_warehouses": ("PostgreSQL inventory.warehouses", "Instantanés des entrepôts", []),
    "pg_stock": ("PostgreSQL inventory.stock", "Instantanés du stock", []),
    "mongo_catalog": ("MongoDB market.catalog", "Instantanés du catalogue lorsqu'un produit change", []),
}


# =============================================================================================== CURATED (qualité)
def curated_specs() -> list[dict]:
    pos = lambda c: F.col(c) > 0     # noqa: E731
    return [
        {"name": "orders", "staging": "orders", "key": ["id"], "rules": [
            T.Rule("id_not_null", F.col("id").isNotNull()), T.Rule("customer_id_not_null", F.col("customer_id").isNotNull()),
            T.Rule("created_at_not_null", F.col("created_at").isNotNull()),
            T.Rule("total_cents_in_range", F.col("total_cents").between(1, 10_000_000)), T.Rule("status_known", F.col("status").isin(*STATUSES))]},
        {"name": "order_lines", "staging": "order_lines", "key": ["order_id", "line_no"], "rules": [
            T.Rule("product_id_not_null", F.col("product_id").isNotNull()), T.Rule("quantity_positive", pos("quantity")), T.Rule("unit_price_positive", pos("unit_price_cents"))]},
        {"name": "clickstream", "staging": "clickstream", "key": ["event_id"], "rules": [
            T.Rule("user_id_not_empty", F.col("user_id").isNotNull() & (F.length(F.trim("user_id")) > 0)),
            T.Rule("event_type_known", F.col("event_type").isin("page_view", "add_to_cart", "search")), T.Rule("event_time_not_null", F.col("event_time").isNotNull())]},
        {"name": "stock_events", "staging": "stock_events", "key": ["event_id"], "rules": [
            T.Rule("ids_not_null", F.col("product_id").isNotNull() & F.col("warehouse_id").isNotNull()),
            T.Rule("quantity_after_not_negative", F.col("quantity_after") >= 0), T.Rule("reason_known", F.col("reason").isin("reserved", "released", "adjusted")),
            T.Rule("capacity_positive", pos("warehouse_capacity"))]},
        {"name": "warehouses", "staging": "warehouses", "key": ["id"], "rules": [T.Rule("capacity_positive", pos("capacity_units"))]},
    ]


def build_curated(lake: Lake, run_id: str) -> None:
    for spec in curated_specs():
        if not lake.has("staging", spec["staging"]):
            continue
        df = lake.read("staging", spec["staging"])
        valid, invalid, report = T.apply_rules(df, spec["rules"], unique_key=spec["key"])
        total = max((r["checked"] for r in report), default=0)
        bad_rows = invalid.count()
        score = round(100.0 * (total - bad_rows) / total, 2) if total else 100.0
        lake.store.upsert(valid, lake.path("curated", spec["name"]), spec["key"])
        if bad_rows:                                         # quarantaine : on garde la ligne ET la raison (pas de perte silencieuse)
            q = invalid.withColumn("_quarantined_at", F.lit(lake.now()))
            lake.store.upsert(q, lake.path(QUARANTINE_BUCKET, spec["name"]), spec["key"])
        for r in report:
            lake.quality.append({"run_id": run_id, "dataset": f"curated.{spec['name']}", **r, "run_at": lake.now()})
        if lake.has("curated", spec["name"]):
            lake.register("curated", spec["name"], f"staging.{spec['staging']}", f"{spec['staging']} validé par {len(spec['rules']) + 1} règles de qualité",
                          [f"staging.{spec['staging']}"], "data-engineering", score)
        jlog("curated_built", dataset=spec["name"], rows=total, quarantined=bad_rows, quality_score=score)


# =============================================================================================== CONSUMPTION
def build_consumption(lake: Lake) -> None:
    c = lambda name: lake.path("consumption", name)         # noqa: E731
    owner = "analytics"
    if lake.has("curated", "orders"):
        orders = lake.read("curated", "orders")
        paid = F.col("status").isin(*PAID_LIKE)
        daily = (orders.groupBy(F.to_date("created_at").alias("day"))
                 .agg(F.count("*").alias("orders"), F.sum(F.when(paid, 1).otherwise(0)).alias("paid_orders"),
                      F.sum(F.when(F.col("status") == "payment_failed", 1).otherwise(0)).alias("failed_orders"),
                      F.coalesce(F.sum(F.when(paid, F.col("total_cents"))), F.lit(0)).alias("revenue_cents"))
                 .withColumn("avg_basket_cents", F.when(F.col("paid_orders") > 0, F.round(F.col("revenue_cents") / F.col("paid_orders"))).otherwise(0)))
        lake.store.overwrite(daily, c("daily_sales"))
        lake.register("consumption", "daily_sales", "curated.orders", "Ventes par jour : commandes, payées, échecs, CA, panier moyen", ["curated.orders"], owner)
        if lake.has("curated", "order_lines"):
            lines = lake.read("curated", "order_lines").join(orders.filter(paid).select(F.col("id").alias("order_id"), F.to_date("created_at").alias("day")), "order_id")
            top = lines.groupBy("day", "product_id").agg(F.sum("quantity").alias("units"), F.sum(F.col("quantity") * F.col("unit_price_cents")).alias("revenue_cents"))
            if lake.has("staging", "catalog"):
                top = top.join(lake.read("staging", "catalog").select("product_id", "name", "category"), "product_id", "left")
            lake.store.overwrite(top, c("top_products_daily"))
            lake.register("consumption", "top_products_daily", "curated.order_lines + curated.orders + staging.catalog", "Produits les plus vendus par jour", ["curated.order_lines", "curated.orders", "staging.catalog"], owner)
    if lake.has("curated", "stock_events"):
        ev = lake.read("curated", "stock_events")
        fill = (ev.groupBy("warehouse_id", F.date_trunc("hour", "event_time").alias("hour"))
                .agg(F.max(F.struct("event_time", "warehouse_units")).getField("warehouse_units").alias("units"),
                     F.max(F.struct("event_time", "warehouse_capacity")).getField("warehouse_capacity").alias("capacity"))
                .withColumn("fill_pct", F.round(F.col("units") * 100.0 / F.col("capacity"), 1))
                .withColumn("saturated", F.col("fill_pct") > 90))
        lake.store.overwrite(fill, c("warehouse_fill_hourly"))
        lake.register("consumption", "warehouse_fill_hourly", "curated.stock_events", "Taux de remplissage horaire par entrepôt, drapeau saturation > 90 %", ["curated.stock_events"], "logistics")
    if lake.has("curated", "clickstream"):
        clicks = lake.read("curated", "clickstream")
        funnel = (clicks.groupBy(F.date_trunc("hour", "event_time").alias("hour"))
                  .agg(F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("page_views"),
                       F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("add_to_cart")))
        if lake.has("staging", "order_events"):
            placed = (lake.read("staging", "order_events").filter(F.col("event_type").isin("order_paid", "order_payment_failed"))
                      .groupBy(F.date_trunc("hour", "event_time").alias("hour")).agg(F.count("*").alias("orders")))
            funnel = funnel.join(placed, "hour", "left").na.fill(0, ["orders"])
        lake.store.overwrite(funnel, c("conversion_hourly"))
        lake.register("consumption", "conversion_hourly", "curated.clickstream + staging.order_events", "Entonnoir de conversion par heure : visites, ajouts au panier, commandes", ["curated.clickstream", "staging.order_events"], "marketing")


def register_upstream(lake: Lake) -> None:
    for name, (src, desc, up) in RAW_META.items():
        if lake.has("raw", name):
            lake.register("raw", name, src, desc, up, "data-engineering")
    for name, (src, desc, up) in STAGING_META.items():
        if lake.has("staging", name):
            lake.register("staging", name, src, desc, up, "data-engineering")


# =============================================================================================== catalogue + exécution
def publish_catalog(lake: Lake, conn) -> None:
    """Catalogue de données + rapport qualité -> PostgreSQL (schéma analytics), lus par l'API Dashboard."""
    import json
    with conn.cursor() as cur:
        for d in lake.datasets:
            cur.execute(
                "INSERT INTO analytics.dataset_catalog (dataset, zone, format, location, source, owner, description, row_count, delta_version, columns, upstream, quality_score, last_updated) "
                "VALUES (%(dataset)s, %(zone)s, %(format)s, %(location)s, %(source)s, %(owner)s, %(description)s, %(row_count)s, %(delta_version)s, %(columns)s::jsonb, %(upstream)s, %(quality_score)s, %(last_updated)s) "
                "ON CONFLICT (dataset) DO UPDATE SET format = EXCLUDED.format, location = EXCLUDED.location, source = EXCLUDED.source, owner = EXCLUDED.owner, "
                "description = EXCLUDED.description, row_count = EXCLUDED.row_count, delta_version = EXCLUDED.delta_version, columns = EXCLUDED.columns, "
                "upstream = EXCLUDED.upstream, quality_score = EXCLUDED.quality_score, last_updated = EXCLUDED.last_updated",
                {**d, "columns": json.dumps(d["columns"])})
        for q in lake.quality:
            cur.execute("INSERT INTO analytics.quality_report (run_id, dataset, rule, checked, failed, pass_rate, run_at) VALUES (%(run_id)s, %(dataset)s, %(rule)s, %(checked)s, %(failed)s, %(pass_rate)s, %(run_at)s)", q)
        cur.execute("DELETE FROM analytics.quality_report WHERE run_at < %s - interval '1 day'", (lake.now(),))


def run_once(lake: Lake, src, salt: str, publish=None) -> str:
    run_id = uuid.uuid4().hex[:12]
    lake.datasets.clear()
    lake.quality.clear()
    ingest_raw_batch(lake, src, run_id)
    build_staging(lake, salt)
    register_upstream(lake)
    build_curated(lake, run_id)
    build_consumption(lake)
    if publish:
        publish(lake)
    jlog("lakehouse_run_done", run_id=run_id, datasets=len(lake.datasets))
    return run_id


def main() -> None:
    spark = build_spark("market-lakehouse-batch")
    lake = Lake(spark, DeltaStore(spark))
    src, interval, salt = PgMongoSources(spark), int(os.environ.get("BATCH_INTERVAL_S", "120")), os.environ["PII_SALT"]

    def publish(l: Lake):
        with pg_connect() as conn:
            publish_catalog(l, conn)

    while True:
        try:
            run_once(lake, src, salt, publish)
        except Exception as exc:             # noqa: BLE001  une erreur ne tue pas la boucle : prochain essai au lot suivant
            jlog("lakehouse_run_failed", error=str(exc)[:500])
        if interval <= 0 or "--once" in sys.argv:
            break
        time.sleep(interval)


if __name__ == "__main__":
    main()
