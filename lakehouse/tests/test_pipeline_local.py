"""Teste l'orchestration du pipeline 4 zones (raw -> staging -> curated -> consumption, qualité, quarantaine, catalogue)
sur disque local avec ParquetStore. Les appels propres à Delta/MinIO (MERGE, time travel) ne sont pas exercés ici."""
import json
from datetime import date, datetime, timezone

import psycopg
import pytest
from pyspark.sql import functions as F

from jobs import batch_pipeline as B
from jobs.lake import ParquetStore
from market_common.events import make_event

NOW = datetime(2026, 12, 9, 10, 0, 0, tzinfo=timezone.utc)


def t(s):
    return datetime.fromisoformat(s).replace(tzinfo=timezone.utc)


class FrameSources:
    """Remplace JDBC/MongoDB : mêmes méthodes, petits DataFrames, filtrage incrémental comme en production."""

    def __init__(self, spark):
        self.spark = spark
        self.extra_orders = []

    def customers(self):
        return self.spark.createDataFrame([(1, "claire.martin@example.com", "Claire M.", NOW), (2, "yanis.b@example.com", "Yanis B.", NOW)],
                                          "id long, email string, full_name string, created_at timestamp")

    def warehouses(self):
        return self.spark.createDataFrame([(1, "Paris", 424), (2, "Lyon", 453)], "id int, name string, capacity_units int")

    def stock(self):
        return self.spark.createDataFrame([(1, 1, 50, NOW), (2, 1, 60, NOW)], "product_id long, warehouse_id int, quantity int, updated_at timestamp")

    def orders(self, since):
        rows = [(1, 1, "paid", 8999, None, t("2026-12-08T09:00:00"), t("2026-12-08T09:00:00")), (2, 2, "payment_failed", 25000, "amount_exceeds_limit", t("2026-12-08T10:00:00"), t("2026-12-08T10:00:00")),
                (3, 1, "delivered", -50, None, t("2026-12-09T08:00:00"), t("2026-12-09T08:00:00")),         # montant négatif : invalide
                (4, 2, "teleporte", 1000, None, t("2026-12-09T08:30:00"), t("2026-12-09T08:30:00"))] + self.extra_orders  # statut inconnu : invalide
        df = self.spark.createDataFrame(rows, "id long, customer_id long, status string, total_cents long, failure_reason string, created_at timestamp, updated_at timestamp")
        return df.filter(F.col("updated_at") > F.lit(since)) if since else df

    def order_lines(self, since):
        rows = [(1, 1, 1, 1, 8999, t("2026-12-08T09:00:00")), (2, 1, 6, 2, 12500, t("2026-12-08T10:00:00")), (3, 1, 2, 0, 7400, t("2026-12-09T08:00:00"))]
        df = self.spark.createDataFrame(rows, "order_id long, line_no int, product_id long, quantity int, unit_price_cents long, order_created_at timestamp")
        return df.filter(F.col("order_created_at") > F.lit(since)) if since else df

    def catalog(self):
        return self.spark.createDataFrame([(1, "Casque audio Aria X", "Audio", 8999, "EUR", "active", "d", NOW, NOW), (6, "Montre connectée Pulse", "Wearable", 14900, "EUR", "active", "d", NOW, NOW)],
                                          "product_id long, name string, category string, price_cents long, currency string, status string, description string, created_at timestamp, updated_at timestamp")


def kafka_line(topic, event_type, payload, at, event_id=None):
    e = make_event(event_type, payload, "test")
    e["event_time"] = at
    if event_id:
        e["event_id"] = event_id
    return (None, json.dumps(e), topic, 0, 0, t(at), date.today())


@pytest.fixture
def lake(spark, tmp_path):
    store = ParquetStore(spark)
    l = B.Lake(spark, store, path_fn=lambda zone, name: str(tmp_path / zone / name), now_fn=lambda: NOW)
    rows = [
        kafka_line("market.orders", "order_paid", {"order_id": 1, "customer_id": 1, "total_cents": 8999, "status": "paid", "lines": []}, "2026-12-09T09:00:10.000+00:00", "evt-1"),
        kafka_line("market.orders", "order_paid", {"order_id": 1, "customer_id": 1, "total_cents": 8999, "status": "paid", "lines": []}, "2026-12-09T09:00:10.000+00:00", "evt-1"),   # doublon at-least-once
        kafka_line("market.orders", "order_payment_failed", {"order_id": 2, "customer_id": 2, "total_cents": 25000, "status": "payment_failed", "lines": []}, "2026-12-09T09:05:10.000+00:00", "evt-2"),
        kafka_line("market.clickstream", "page_view", {"user_id": "u1", "session_id": "s1", "page": "/"}, "2026-12-09T09:00:00.000+00:00", "clk-1"),
        kafka_line("market.clickstream", "add_to_cart", {"user_id": "u1", "session_id": "s1", "product_id": 1}, "2026-12-09T09:01:00.000+00:00", "clk-2"),
        kafka_line("market.clickstream", "page_view", {"user_id": None, "session_id": "s2", "page": "/"}, "2026-12-09T09:02:00.000+00:00", "clk-bad1"),            # user_id manquant
        kafka_line("market.clickstream", "page_view", {"user_id": "  ", "session_id": "s3", "page": "/"}, "2026-12-09T09:02:30.000+00:00", "clk-bad2"),             # user_id vide
        kafka_line("market.clickstream", "hack", {"user_id": "u9"}, "2026-12-09T09:03:00.000+00:00", "clk-bad3"),                                                       # type inconnu
        kafka_line("market.stock", "stock_changed", {"product_id": 1, "warehouse_id": 1, "delta": -1, "quantity_after": 49, "reason": "reserved", "order_id": 1, "warehouse_units": 385, "warehouse_capacity": 424}, "2026-12-09T09:00:11.000+00:00", "stk-1"),
        kafka_line("market.stock", "stock_changed", {"product_id": 1, "warehouse_id": 1, "delta": -1, "quantity_after": -3, "reason": "reserved", "order_id": 5, "warehouse_units": 384, "warehouse_capacity": 424}, "2026-12-09T09:30:00.000+00:00", "stk-bad"),   # stock négatif
    ]
    df = spark.createDataFrame(rows, "key string, value string, topic string, partition int, offset long, timestamp timestamp, ingest_date date")
    store.append(df, l.path("raw", "kafka_events"))
    return l


def test_full_pipeline_four_zones(spark, lake, tmp_path):
    src = FrameSources(spark)
    B.run_once(lake, src, "salt-demo")
    rd = lambda zone, name: lake.read(zone, name)     # noqa: E731

    # RAW : tel que reçu (3 lignes de commandes supplémentaires non filtrées), estampillé
    assert rd("raw", "pg_orders").count() == 4 and {"_ingest_ts", "_batch_id"} <= set(rd("raw", "pg_orders").columns)
    # STAGING : événements dédoublonnés, PII pseudonymisée
    assert rd("staging", "order_events").count() == 2
    cust = rd("staging", "customers")
    assert "email" not in cust.columns and "full_name" not in cust.columns and cust.count() == 2
    assert all(len(r.customer_pseudo_id) == 20 for r in cust.collect())
    # CURATED : les lignes invalides sont écartées et mises en quarantaine avec la raison
    assert sorted(r.id for r in rd("curated", "orders").collect()) == [1, 2]
    q = {r.id: sorted(r._failed_rules) for r in lake.read("quarantine", "orders").collect()}
    assert q == {3: ["total_cents_in_range"], 4: ["status_known"]}
    assert sorted(r.event_id for r in rd("curated", "clickstream").collect()) == ["clk-1", "clk-2"]
    assert {r.event_id: sorted(r._failed_rules) for r in lake.read("quarantine", "clickstream").collect()} == {
        "clk-bad1": ["user_id_not_empty"], "clk-bad2": ["user_id_not_empty"], "clk-bad3": ["event_type_known"]}
    assert [r.event_id for r in lake.read("quarantine", "stock_events").collect()] == ["stk-bad"]
    assert [r.order_id for r in rd("curated", "order_lines").collect()] == [1, 2] or sorted(r.order_id for r in rd("curated", "order_lines").collect()) == [1, 2]
    # CONSUMPTION
    sales = {str(r.day): r for r in rd("consumption", "daily_sales").collect()}
    assert sales["2026-12-08"].orders == 2 and sales["2026-12-08"].paid_orders == 1 and sales["2026-12-08"].failed_orders == 1
    assert sales["2026-12-08"].revenue_cents == 8999 and sales["2026-12-08"].avg_basket_cents == 8999
    top = {r.product_id: r for r in rd("consumption", "top_products_daily").collect()}
    assert top[1].name == "Casque audio Aria X" and top[1].units == 1 and 6 not in top                  # commande 2 (paiement refusé) exclue du top
    assert rd("consumption", "conversion_hourly").first().page_views == 1
    # CATALOGUE + QUALITÉ
    names = {d["dataset"]: d for d in lake.datasets}
    assert {"raw.kafka_events", "staging.customers", "curated.orders", "consumption.daily_sales"} <= set(names)
    assert names["curated.orders"]["upstream"] == ["staging.orders"] and names["curated.orders"]["quality_score"] == 50.0
    assert names["consumption.daily_sales"]["owner"] == "analytics" and names["curated.orders"]["row_count"] == 2
    by = {(r["dataset"], r["rule"]): r for r in lake.quality}
    assert by[("curated.orders", "status_known")]["failed"] == 1 and by[("curated.clickstream", "user_id_not_empty")]["failed"] == 2


def test_pipeline_is_idempotent_and_incremental(spark, lake):
    src = FrameSources(spark)
    B.run_once(lake, src, "salt-demo")
    counts = {n: lake.read(z, n).count() for z, n in (("staging", "order_events"), ("curated", "orders"), ("curated", "clickstream"), ("quarantine", "orders"))}
    B.run_once(lake, src, "salt-demo")                                         # 2e passage sans nouvelle donnée
    assert counts == {n: lake.read(z, n).count() for z, n in (("staging", "order_events"), ("curated", "orders"), ("curated", "clickstream"), ("quarantine", "orders"))}
    assert lake.read("raw", "pg_orders").count() == 4                          # extraction incrémentale : rien d'ajouté
    src.extra_orders = [(5, 1, "paid", 3000, None, t("2026-12-09T09:30:00"), t("2026-12-09T09:30:00"))]
    B.run_once(lake, src, "salt-demo")
    assert lake.read("raw", "pg_orders").count() == 5 and sorted(r.id for r in lake.read("curated", "orders").collect()) == [1, 2, 5]


def test_catalog_and_quality_are_published_to_postgres(spark, lake):
    conn = psycopg.connect("postgresql://spark_writer:s@127.0.0.1:5432/market", autocommit=True)
    conn.execute("TRUNCATE analytics.dataset_catalog, analytics.quality_report")
    B.run_once(lake, FrameSources(spark), "salt-demo", publish=lambda l: B.publish_catalog(l, conn))
    row = conn.execute("SELECT zone, owner, row_count, upstream, quality_score FROM analytics.dataset_catalog WHERE dataset = 'curated.orders'").fetchone()
    assert row[0] == "curated" and row[1] == "data-engineering" and row[2] == 2 and row[3] == ["staging.orders"] and float(row[4]) == 50.0
    assert conn.execute("SELECT count(*) FROM analytics.dataset_catalog").fetchone()[0] >= 12
    assert conn.execute("SELECT failed FROM analytics.quality_report WHERE dataset = 'curated.orders' AND rule = 'total_cents_in_range'").fetchone()[0] == 1
    conn.close()
