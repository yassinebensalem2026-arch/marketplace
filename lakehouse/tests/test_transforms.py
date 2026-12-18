import json
from datetime import datetime, timezone

import pytest
from pyspark.sql import functions as F

from jobs import alerts as A
from jobs import transforms as T
from jobs.sinks import latest_by_warehouse, latest_velocity
from market_common.events import make_event


def ev(event_type, payload, at, producer="test", **extra):
    e = make_event(event_type, payload, producer)
    e["event_time"] = at
    e.update(extra)
    return json.dumps(e)


def kafka_df(spark, topic, events):
    rows = [(None, v, topic, 0, i, datetime(2026, 12, 9, 10, 0, 0)) for i, v in enumerate(events)]
    return spark.createDataFrame(rows, "key string, value string, topic string, partition int, offset long, timestamp timestamp")


def utc(s):
    return datetime.fromisoformat(s).astimezone(timezone.utc)


def test_parse_envelope_and_order_events(spark):
    lines = [ev("order_paid", {"order_id": 1, "customer_id": 7, "total_cents": 5000, "status": "paid", "lines": []}, "2026-12-09T10:00:05.100+00:00"),
             ev("order_payment_failed", {"order_id": 2, "customer_id": 8, "total_cents": 30000, "status": "payment_failed", "failure_reason": "amount_exceeds_limit", "lines": []}, "2026-12-09T10:00:40.000+00:00"),
             ev("stock_changed", {"product_id": 1}, "2026-12-09T10:00:41.000+00:00")]
    parsed = T.parse_envelope(kafka_df(spark, "market.orders", lines))
    rows = T.order_events(parsed).orderBy("order_id").collect()
    assert [(r.order_id, r.event_type, r.total_cents, r.failure_reason) for r in rows] == [(1, "order_paid", 5000, None), (2, "order_payment_failed", 30000, "amount_exceeds_limit")]


def test_kpi_windows_count_revenue_and_failures(spark):
    lines = [ev("order_paid", {"order_id": i, "customer_id": 1, "total_cents": 1000 * i, "status": "paid", "lines": []}, f"2026-12-09T10:00:{10 + i}.000+00:00") for i in range(1, 4)]
    lines += [ev("order_payment_failed", {"order_id": 9, "customer_id": 1, "total_cents": 25000, "status": "payment_failed", "lines": []}, "2026-12-09T10:00:50.000+00:00"),
              ev("order_paid", {"order_id": 10, "customer_id": 1, "total_cents": 700, "status": "paid", "lines": []}, "2026-12-09T10:01:05.000+00:00"),
              ev("order_rejected", {"order_id": 11, "customer_id": 1, "total_cents": 700, "status": "rejected", "lines": []}, "2026-12-09T10:01:06.000+00:00")]
    out = T.kpi_windows(T.order_events(T.parse_envelope(kafka_df(spark, "market.orders", lines)))).orderBy("window_start").collect()
    assert len(out) == 2
    w1, w2 = out
    assert (w1.orders, w1.paid_orders, w1.failed_payments, w1.revenue_cents) == (4, 3, 1, 6000)     # le refus ne compte pas dans le CA
    assert (w2.orders, w2.paid_orders, w2.failed_payments, w2.revenue_cents) == (1, 1, 0, 700)      # order_rejected n'est pas une commande passée


def stock_line(pid, wh, delta, after, at, reason="reserved", units=300, cap=400):
    return ev("stock_changed", {"product_id": pid, "warehouse_id": wh, "delta": delta, "quantity_after": after, "reason": reason, "order_id": 1,
                                "warehouse_units": units, "warehouse_capacity": cap}, at)


def test_product_velocity_gives_eta_and_picks_covering_window(spark):
    lines = [stock_line(1, 1, -2, 18, "2026-12-09T10:00:10.000+00:00"), stock_line(1, 1, -3, 15, "2026-12-09T10:01:10.000+00:00"),
             stock_line(1, 1, -5, 10, "2026-12-09T10:02:10.000+00:00"), stock_line(2, 1, -1, 90, "2026-12-09T10:02:20.000+00:00"),
             stock_line(1, 1, 50, 60, "2026-12-09T10:02:30.000+00:00", reason="adjusted")]
    stock = T.stock_events(T.parse_envelope(kafka_df(spark, "market.stock", lines)))
    rows = [r.asDict() for r in T.product_velocity(stock).collect()]
    best = {r["product_id"]: r for r in latest_velocity([{**r, "window_end": r["window_end"].astimezone(timezone.utc), "last_event_time": r["last_event_time"].astimezone(timezone.utc)} for r in rows])}
    p1 = best[1]
    assert p1["units_window"] == 10 and p1["quantity"] == 60       # 2+3+5 vendus (le réassort 'adjusted' n'est pas une vente) ; dernier stock = 60
    assert p1["minutes_to_stockout"] == 30.0                       # 60 / (10 unités / 5 min)
    assert best[2]["units_window"] == 1


def test_warehouse_fill_rate(spark):
    lines = [stock_line(1, 1, -1, 5, "2026-12-09T10:00:10.000+00:00", units=380, cap=424), stock_line(2, 1, -1, 5, "2026-12-09T10:00:50.000+00:00", units=379, cap=424),
             stock_line(3, 2, -1, 5, "2026-12-09T10:00:20.000+00:00", units=100, cap=400)]
    rows = {r.warehouse_id: r for r in T.warehouse_fill(T.stock_events(T.parse_envelope(kafka_df(spark, "market.stock", lines)))).collect()}
    assert rows[1].units == 379 and float(rows[1].fill_pct) == pytest.approx(89.4, abs=0.05)      # dernier événement de la fenêtre
    assert float(rows[2].fill_pct) == 25.0


def test_pseudonymization_removes_pii_and_is_stable(spark):
    df = spark.createDataFrame([(1, "Claire.Martin@Example.com ", "Claire M.", datetime(2026, 1, 1)), (2, "claire.martin@example.com", "Autre", datetime(2026, 1, 2))],
                               "id long, email string, full_name string, created_at timestamp")
    out = T.pseudonymize_customers(df, "salt-demo")
    assert out.columns == ["customer_id", "customer_pseudo_id", "created_at"]            # ni email ni nom
    a, b = [r.customer_pseudo_id for r in out.orderBy("customer_id").collect()]
    assert a == b and len(a) == 20 and "@" not in a                                        # même email (casse/espaces ignorés) -> même code
    other = T.pseudonymize_customers(df, "autre-sel").first().customer_pseudo_id
    assert other != a                                                                      # le sel change le code


def test_quality_rules_quarantine_bad_rows_and_report(spark):
    df = spark.createDataFrame([(1, 5000, "paid"), (2, -5, "paid"), (3, None, "paid"), (4, 100, "inconnu"), (5, 900, "delivered"), (5, 900, "delivered")],
                               "order_id long, total_cents long, status string")
    rules = [T.Rule("total_cents_not_null", F.col("total_cents").isNotNull()), T.Rule("total_cents_positive", F.col("total_cents") > 0),
             T.Rule("status_known", F.col("status").isin("pending", "paid", "preparing", "delivered", "payment_failed", "rejected"))]
    valid, invalid, report = T.apply_rules(df, rules, unique_key=["order_id"])
    assert [r.order_id for r in valid.collect()] == [1]
    bad = {r.order_id: sorted(r._failed_rules) for r in invalid.collect() if r.order_id != 5}
    assert bad == {2: ["total_cents_positive"], 3: ["total_cents_not_null", "total_cents_positive"], 4: ["status_known"]}
    by_rule = {r["rule"]: r for r in report}
    assert by_rule["total_cents_not_null"]["failed"] == 1 and by_rule["unique_order_id"]["failed"] == 2      # les deux copies du doublon
    assert by_rule["status_known"]["checked"] == 6 and by_rule["status_known"]["pass_rate"] == pytest.approx(83.33, abs=0.01)


def test_alert_rules_and_deterministic_dedupe_keys():
    end = utc("2026-12-09T10:02:30+00:00")
    rows = [{"product_id": 1, "quantity": 4, "minutes_to_stockout": 12.0, "window_end": end, "units_window": 5},
            {"product_id": 2, "quantity": 90, "minutes_to_stockout": 400.0, "window_end": end, "units_window": 1},
            {"product_id": 3, "quantity": 40, "minutes_to_stockout": 20.0, "window_end": end, "units_window": 10}]
    got = A.stock_alerts(rows, {1: "Casque audio Aria X"})
    assert [a.entity_id for a in got] == ["1", "3"] and got[0].severity == "critical" and "Casque audio Aria X" in got[0].title
    again = A.stock_alerts(rows)
    assert [a.dedupe_key for a in got] == [a.dedupe_key for a in again]                 # clé déterministe : un rejeu ne duplique pas
    later = A.stock_alerts([{**rows[0], "window_end": utc("2026-12-09T10:09:30+00:00")}])
    assert later[0].dedupe_key != got[0].dedupe_key                                     # autre créneau de 5 min : nouvelle alerte
    sat = A.saturation_alerts([{"warehouse_id": 1, "fill_pct": 94.3, "units": 400, "capacity": 424, "window_end": end}, {"warehouse_id": 2, "fill_pct": 60.0, "units": 1, "capacity": 2, "window_end": end}])
    assert [a.entity_id for a in sat] == ["1"]
    pay = A.payment_failure_alerts([{"orders": 6, "failed_payments": 4, "window_end": end}, {"orders": 20, "failed_payments": 2, "window_end": end}])
    assert len(pay) == 1 and pay[0].alert_type == "payment_failure_spike"


def test_latest_by_warehouse_keeps_newest_window():
    rows = [{"warehouse_id": 1, "window_end": utc("2026-12-09T10:01:00+00:00"), "fill_pct": 80}, {"warehouse_id": 1, "window_end": utc("2026-12-09T10:02:00+00:00"), "fill_pct": 91}]
    assert latest_by_warehouse(rows)[0]["fill_pct"] == 91
