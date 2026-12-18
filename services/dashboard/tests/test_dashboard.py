import json

import httpx
import psycopg
import pytest
from httpx import ASGITransport, MockTransport, Response

from testsupport import HOST, PASSWORDS, dsn, running

from dashboard_service.main import app
from market_common.resilience import ServiceClient


def prom_result(rows):
    return {"status": "success", "data": {"result": rows}}


def sample(metric, value):
    return {"metric": metric, "value": [0, str(value)]}


def prometheus_handler(orders_err="0.0", payments_err="0.05"):
    def handler(request: httpx.Request) -> Response:
        if request.url.path == "/api/v1/alerts":
            return Response(200, json={"data": {"alerts": [{"labels": {"alertname": "ServiceDegraded", "service": "payments-service", "severity": "warning"}, "annotations": {"summary": "payments dégradé"}, "state": "firing", "activeAt": "2026-12-09T10:00:00Z"}]}})
        q = request.url.params["query"]
        if q == "up":
            return Response(200, json=prom_result([sample({"job": j}, 1) for j in ("orders-service", "inventory-service", "payments-service", "catalog-service", "auth-service", "dashboard-service", "spark-streaming")]))
        if q.startswith("histogram_quantile") and "service" in q:
            return Response(200, json=prom_result([sample({"service": "orders-service"}, 0.058), sample({"service": "payments-service"}, 0.134)]))
        if q.startswith("sum by (service) (rate(http_requests_total{status"):
            return Response(200, json=prom_result([sample({"service": "orders-service"}, orders_err), sample({"service": "payments-service"}, payments_err)]))
        if q == "sum by (service) (rate(http_requests_total[1m]))":
            return Response(200, json=prom_result([sample({"service": "orders-service"}, 4.2)]))
        if q == "sum(spark_stream_lag_messages)":
            return Response(200, json=prom_result([sample({}, 12)]))
        if q == "sum(spark_stream_input_rows_per_second)":
            return Response(200, json=prom_result([sample({}, 95.5)]))
        if q.startswith("time() - max"):
            return Response(200, json=prom_result([sample({}, 4)]))
        if "circuit_breaker_state" in q:
            return Response(200, json=prom_result([sample({"service": "orders-service", "target": "payments"}, 1)]))
        return Response(200, json=prom_result([]))
    return handler


def inventory_handler(request: httpx.Request) -> Response:
    return Response(200, json=[{"product_id": 1, "quantity": 12}, {"product_id": 2, "quantity": 0}, {"product_id": 3, "quantity": 34}, {"product_id": 4, "quantity": 500}])


def catalog_handler(request: httpx.Request) -> Response:
    ids = json.loads(request.content)["variables"]["ids"]
    return Response(200, json={"data": {"productsByIds": [{"productId": i, "name": f"Produit {i}"} for i in ids]}})


@pytest.fixture
async def client():
    spark = psycopg.connect(f"postgresql://spark_writer:{PASSWORDS['spark']}@{HOST}:5432/market", autocommit=True)
    spark.execute("TRUNCATE analytics.kpi_window, analytics.alerts, analytics.product_velocity, analytics.warehouse_fill, analytics.dataset_catalog, analytics.quality_report")
    spark.execute("INSERT INTO analytics.kpi_window (window_start, window_end, orders, paid_orders, failed_payments, revenue_cents, page_views, add_to_cart) "
                  "VALUES (date_trunc('minute', now()), date_trunc('minute', now()) + interval '1 minute', 10, 8, 2, 64000, 120, 30), "
                  "(date_trunc('minute', now()) - interval '1 minute', date_trunc('minute', now()), 5, 5, 0, 20000, 60, 10)")
    spark.execute("INSERT INTO analytics.product_velocity (product_id, quantity, units_5m, minutes_to_stockout, window_end) VALUES (1, 12, 4, 15.0, now())")
    spark.execute("INSERT INTO analytics.alerts (dedupe_key, alert_type, severity, entity_id, title, event_time) VALUES ('k1', 'stock_out_imminent', 'critical', '1', 'Rupture imminente — Produit 1', now())")
    spark.execute("INSERT INTO analytics.alerts (dedupe_key, alert_type, severity, entity_id, title, event_time) VALUES ('w1', 'warehouse_saturation', 'warning', '1', 'Entrepôt 1 saturé — 90.6 % de remplissage', now() - interval '5 minutes')")
    spark.execute("INSERT INTO analytics.alerts (dedupe_key, alert_type, severity, entity_id, title, event_time) VALUES ('w2', 'warehouse_saturation', 'warning', '1', 'Entrepôt 1 saturé — 90.6 % de remplissage', now())")
    spark.execute("INSERT INTO analytics.dataset_catalog (dataset, zone, format, location, source, owner, row_count, delta_version, upstream, quality_score, last_updated) "
                  "VALUES ('curated.orders', 'curated', 'delta', 's3a://curated/orders', 'staging.order_events', 'data-eng', 100, 3, ARRAY['staging.order_events'], 99.5, now())")
    spark.execute("INSERT INTO analytics.quality_report (run_id, dataset, rule, checked, failed, pass_rate, run_at) VALUES ('r1', 'curated.orders', 'amount_positive', 100, 1, 99.0, now())")
    async with running(app, dsn("dashboard")):
        for name in ("inventory", "catalog", "prometheus"):
            await getattr(app.state, name).aclose()
        app.state.inventory = ServiceClient("dashboard-service", "inventory", "http://inv", None, retries=0, transport=MockTransport(inventory_handler))
        app.state.catalog = ServiceClient("dashboard-service", "catalog", "http://cat", None, retries=0, transport=MockTransport(catalog_handler))
        app.state.prometheus = ServiceClient("dashboard-service", "prometheus", "http://prom", None, retries=0, transport=MockTransport(prometheus_handler()))
        async with httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://dashboard") as c:
            yield c
    spark.close()


async def test_summary_comes_from_real_tables_and_apis(client, bearer):
    s = (await client.get("/v1/dashboard/summary", headers=bearer("analyst"))).json()
    assert s["orders_today"] == 15 and s["revenue_cents"] == 84000 and s["paid_orders"] == 13 and s["failed_payments"] == 2
    assert s["avg_basket_cents"] == round(84000 / 13) and s["page_views"] == 180
    assert s["stockout_rate_pct"] == 25.0 and s["critical_products"] == 2          # 1 produit à 0 sur 4 ; critiques : produit 2 (stock 0) et produit 1 (rupture prévue dans 15 min)
    watch = {w["product_id"]: w for w in s["stock_watch"]}
    assert watch[2]["status"] == "critique" and watch[1]["minutes_to_stockout"] == 15.0 and watch[1]["status"] == "critique" and watch[1]["sales_per_hour"] == 48
    assert watch[3]["status"] == "surveillance" and watch[1]["name"] == "Produit 1" and 4 not in watch
    assert sum(h["orders"] for h in s["hourly_orders"]) == 15


async def test_alerts_feed(client, bearer):
    rows = (await client.get("/v1/dashboard/alerts?limit=5", headers=bearer("logistics"))).json()
    by = {r["alert_type"]: r for r in rows}
    assert by["stock_out_imminent"]["title"].startswith("Rupture imminente") and by["stock_out_imminent"]["age_seconds"] >= 0
    assert len(rows) == 2                                  # l'alerte de saturation levée 2 fois n'apparaît qu'une fois
    assert by["warehouse_saturation"]["occurrences"] == 2


async def test_observability_marks_service_degraded_from_error_rate(client, bearer):
    o = (await client.get("/v1/dashboard/observability", headers=bearer("admin"))).json()
    by = {s["name"]: s for s in o["services"]}
    assert o["available"] and by["Service Paiement"]["status"] == "degraded" and by["Service Paiement"]["error_rate_pct"] == 5.0
    assert by["Service Commandes"]["status"] == "ok" and by["Service Commandes"]["latency_ms"] == 58
    assert o["pipeline"]["status"] == "ok" and o["pipeline"]["lag_messages"] == 12 and o["pipeline"]["throughput_msg_s"] == 95.5
    assert o["breakers"] == [{"service": "orders-service", "target": "payments", "state": "open"}]
    assert o["prometheus_alerts"][0]["name"] == "ServiceDegraded"


async def test_observability_when_prometheus_is_down(client, bearer):
    def down(request):
        raise httpx.ConnectError("refused")
    await app.state.prometheus.aclose()
    app.state.prometheus = ServiceClient("dashboard-service", "prometheus", "http://prom", None, retries=0, transport=MockTransport(down))
    app.state.obs_cache = (0.0, None)
    o = (await client.get("/v1/dashboard/observability", headers=bearer("admin"))).json()
    assert o["available"] is False                      # l'écran affiche « indisponible » au lieu de planter


async def test_summary_degrades_when_stock_service_down(client, bearer):
    def down(request):
        raise httpx.ConnectError("refused")
    await app.state.inventory.aclose()
    app.state.inventory = ServiceClient("dashboard-service", "inventory", "http://inv", None, retries=0, transport=MockTransport(down))
    s = (await client.get("/v1/dashboard/summary", headers=bearer("analyst"))).json()
    assert s["stock_available"] is False and s["orders_today"] == 15       # les chiffres Spark restent affichés


async def test_lakehouse_endpoint(client, bearer):
    l = (await client.get("/v1/dashboard/lakehouse", headers=bearer("analyst"))).json()
    assert l["datasets"][0]["dataset"] == "curated.orders" and l["datasets"][0]["quality_score"] == 99.5
    assert l["quality"][0]["failed"] == 1


async def test_rbac(client, bearer):
    assert (await client.get("/v1/dashboard/summary")).status_code == 401
    assert (await client.get("/v1/dashboard/summary", headers=bearer("service_account"))).status_code == 403
    assert (await client.get("/v1/dashboard/summary", headers=bearer("catalog_manager"))).status_code == 200
    assert (await client.get("/v1/dashboard/observability", headers=bearer("logistics"))).status_code == 403
    assert (await client.get("/v1/dashboard/lakehouse", headers=bearer("catalog_manager"))).status_code == 403
