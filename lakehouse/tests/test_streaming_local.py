"""Teste les VRAIES requêtes de streaming (fenêtres, watermark, état, checkpoint, foreachBatch, UPSERT PostgreSQL)
avec une source fichier à la place de Kafka. Reprise après crash : on relance sur le même checkpoint.
"""
import json
import shutil
from pathlib import Path

import psycopg
import pytest
from pyspark.sql import functions as F

from jobs import streaming_app as S
from market_common.events import make_event

PG = "postgresql://spark_writer:s@127.0.0.1:5432/market"


def fake_kafka(spark, path, topic):
    df = spark.readStream.format("text").load(str(path))
    return df.select(F.lit(None).cast("string").alias("key"), F.col("value"), F.lit(topic).alias("topic"), F.lit(0).alias("partition"),
                     F.lit(0).cast("long").alias("offset"), F.current_timestamp().alias("timestamp"))


def line(event_type, payload, at):
    e = make_event(event_type, payload, "test")
    e["event_time"] = at
    return json.dumps(e)


def order_line(i, at, paid=True, total=5000):
    return line("order_paid" if paid else "order_payment_failed", {"order_id": i, "customer_id": 1, "total_cents": total, "status": "paid" if paid else "payment_failed", "lines": []}, at)


def run_once(spark, df, handler, name, chk):
    """Un « passage » du job : traite tout ce qui est disponible puis s'arrête (comme un redémarrage du conteneur)."""
    q = (df.writeStream.queryName(name).outputMode("update").foreachBatch(handler).option("checkpointLocation", str(chk / name)).trigger(availableNow=True).start())
    q.awaitTermination(120)


@pytest.fixture
def pg():
    conn = psycopg.connect(PG, autocommit=True)
    conn.execute("TRUNCATE analytics.kpi_window, analytics.alerts, analytics.product_velocity, analytics.warehouse_fill")
    yield conn
    conn.close()


def totals(conn):
    return conn.execute("SELECT coalesce(sum(orders),0), coalesce(sum(paid_orders),0), coalesce(sum(failed_payments),0), coalesce(sum(revenue_cents),0) FROM analytics.kpi_window").fetchone()


def test_kpi_stream_is_exactly_once_across_crash_and_replay(spark, pg, tmp_path):
    inbox, chk = tmp_path / "in", tmp_path / "chk"
    inbox.mkdir()
    (inbox / "b1.json").write_text("\n".join([order_line(1, "2026-12-09T10:00:05.000+00:00"), order_line(2, "2026-12-09T10:00:30.000+00:00"),
                                              order_line(3, "2026-12-09T10:00:40.000+00:00", paid=False, total=30000)]) + "\n")
    run_once(spark, S.kpi_stream(fake_kafka(spark, inbox, "market.orders")), S.handle_kpis, "kpis", chk)
    assert totals(pg) == (3, 2, 1, 10000)

    # --- crash : le job s'arrête ; pendant ce temps d'autres événements arrivent (dans la même minute ET dans la suivante)
    (inbox / "b2.json").write_text("\n".join([order_line(4, "2026-12-09T10:00:55.000+00:00"), order_line(5, "2026-12-09T10:01:10.000+00:00", total=2500)]) + "\n")
    # --- redémarrage sur le même checkpoint : aucune perte, aucun doublon
    run_once(spark, S.kpi_stream(fake_kafka(spark, inbox, "market.orders")), S.handle_kpis, "kpis", chk)
    assert totals(pg) == (5, 4, 1, 17500)
    assert pg.execute("SELECT count(*) FROM analytics.kpi_window").fetchone()[0] == 2           # deux fenêtres d'une minute

    # --- crash PENDANT un micro-batch : on supprime son « commit » pour que Spark le rejoue au redémarrage
    commits = sorted((chk / "kpis" / "commits").glob("[0-9]*"))
    commits[-1].unlink()
    (chk / "kpis" / "commits" / f".{commits[-1].name}.crc").unlink(missing_ok=True)
    run_once(spark, S.kpi_stream(fake_kafka(spark, inbox, "market.orders")), S.handle_kpis, "kpis", chk)
    assert totals(pg) == (5, 4, 1, 17500)                                                       # le rejeu est idempotent (UPSERT)


def test_payment_failure_spike_alert_is_raised_once(spark, pg, tmp_path):
    inbox, chk = tmp_path / "in", tmp_path / "chk"
    inbox.mkdir()
    (inbox / "b.json").write_text("\n".join([order_line(i, f"2026-12-09T10:00:{10 + i}.000+00:00", paid=(i > 4), total=25000 if i <= 4 else 3000) for i in range(1, 7)]) + "\n")
    for _ in range(2):                                                                        # 2e passage = rejeu
        shutil.rmtree(chk, ignore_errors=True)
        run_once(spark, S.kpi_stream(fake_kafka(spark, inbox, "market.orders")), S.handle_kpis, "kpis", chk)
    alerts = pg.execute("SELECT alert_type, title FROM analytics.alerts").fetchall()
    assert len(alerts) == 1 and alerts[0][0] == "payment_failure_spike" and "4 sur 6" in alerts[0][1]


def stock_line(pid, wh, delta, after, at, units, reason="reserved"):
    return line("stock_changed", {"product_id": pid, "warehouse_id": wh, "delta": delta, "quantity_after": after, "reason": reason, "order_id": 1,
                                  "warehouse_units": units, "warehouse_capacity": 424}, at)


def test_stock_stream_raises_stockout_and_saturation_alerts(spark, pg, tmp_path):
    inbox, chk = tmp_path / "in", tmp_path / "chk"
    inbox.mkdir()
    (inbox / "s.json").write_text("\n".join([
        stock_line(1, 1, -4, 14, "2026-12-09T10:00:10.000+00:00", 390), stock_line(1, 1, -4, 10, "2026-12-09T10:01:10.000+00:00", 386),
        stock_line(1, 1, -4, 6, "2026-12-09T10:02:10.000+00:00", 382), stock_line(2, 2, -1, 120, "2026-12-09T10:02:15.000+00:00", 200)]) + "\n")
    run_once(spark, S.velocity_stream(fake_kafka(spark, inbox, "market.stock")), S.handle_velocity, "velocity", chk)
    run_once(spark, S.fill_stream(fake_kafka(spark, inbox, "market.stock")), S.handle_fill, "warehouse_fill", chk)
    v = pg.execute("SELECT product_id, quantity, units_5m, minutes_to_stockout FROM analytics.product_velocity ORDER BY product_id").fetchall()
    assert [(r[0], r[1], r[2]) for r in v] == [(1, 6, 12), (2, 120, 1)]
    assert float(v[0][3]) == 2.5                                                              # 6 unités restantes à 12 unités / 5 min
    alerts = pg.execute("SELECT alert_type, entity_id, severity FROM analytics.alerts ORDER BY alert_type, entity_id").fetchall()
    assert ("stock_out_imminent", "1", "critical") in alerts and ("warehouse_saturation", "1", "warning") in alerts
    assert not any(a[1] == "2" for a in alerts)                                               # produit 2 : stock sain, entrepôt 2 : 47 %
    fill = pg.execute("SELECT warehouse_id, units, capacity, fill_pct FROM analytics.warehouse_fill ORDER BY 1").fetchall()
    assert fill[0][:3] == (1, 382, 424) and float(fill[0][3]) == 90.1


def test_clicks_stream_fills_traffic_columns_without_touching_order_columns(spark, pg, tmp_path):
    inbox, chk, ck = tmp_path / "in", tmp_path / "chk", tmp_path / "clk"
    inbox.mkdir(), ck.mkdir()
    (inbox / "o.json").write_text(order_line(1, "2026-12-09T10:00:05.000+00:00") + "\n")
    (ck / "c.json").write_text("\n".join([line("page_view", {"user_id": "u1", "session_id": "s", "page": "/"}, "2026-12-09T10:00:10.000+00:00"),
                                          line("page_view", {"user_id": "u2", "session_id": "s2", "page": "/p/1"}, "2026-12-09T10:00:20.000+00:00"),
                                          line("add_to_cart", {"user_id": "u1", "session_id": "s", "product_id": 1}, "2026-12-09T10:00:30.000+00:00")]) + "\n")
    run_once(spark, S.kpi_stream(fake_kafka(spark, inbox, "market.orders")), S.handle_kpis, "kpis", chk)
    run_once(spark, S.click_stream(fake_kafka(spark, ck, "market.clickstream")), S.handle_clicks, "clicks", chk)
    row = pg.execute("SELECT orders, revenue_cents, page_views, add_to_cart FROM analytics.kpi_window").fetchall()
    assert row == [(1, 5000, 2, 1)]


def test_processed_offsets_sums_partitions_per_topic():
    from jobs.common import processed_offsets
    progress = {"sources": [{"endOffset": {"market.orders": {"0": 10, "1": 5, "2": 7}}}, {"endOffset": {"market.stock": {"0": 3}}}]}
    assert processed_offsets(progress) == {"market.orders": 22, "market.stock": 3}
    assert processed_offsets({}) == {}
