"""API Dashboard : agrège ce que les écrans affichent à partir de VRAIES sources.

  - chiffres du jour, alertes, taux de remplissage : schéma `analytics` (écrit par Spark Streaming / lakehouse)
  - stock restant : API du service Stock (PostgreSQL)    - noms de produits : API GraphQL du Catalogue
  - santé des services : requêtes PromQL sur Prometheus  - catalogue de données du lac : schéma `analytics`
"""
import asyncio
import logging
import time
from datetime import datetime

from fastapi import Query, Request

from market_common.app import create_app
from market_common.config import env
from market_common.db import open_pool
from market_common.resilience import DownstreamError, ServiceClient, ServiceTokenProvider
from market_common.security import require_roles

from . import prom

SERVICE = "dashboard-service"
log = logging.getLogger("dashboard")
TZ = "Europe/Paris"
CRITICAL_QTY, ATTENTION_QTY, WATCH_QTY = 10, 30, 60


async def startup(app):
    app.state.pool = await open_pool(env("DATABASE_URL", required=True))
    provider = ServiceTokenProvider(env("AUTH_URL", "http://auth-service:8000"), "svc:dashboard-api", env("SVC_DASHBOARD_SECRET", ""))
    mk = lambda target, url, tp=provider: ServiceClient(SERVICE, target, url, tp, timeout=2.0, retries=1)  # noqa: E731
    app.state.inventory = mk("inventory", env("INVENTORY_URL", "http://inventory-service:8000"))
    app.state.catalog = mk("catalog", env("CATALOG_URL", "http://catalog-service:8000"))
    app.state.prometheus = mk("prometheus", env("PROMETHEUS_URL", "http://prometheus:9090"), None)
    app.state.obs_cache = (0.0, None)


async def shutdown(app):
    for c in (app.state.inventory, app.state.catalog, app.state.prometheus):
        await c.aclose()
    await app.state.pool.close()


async def readiness(app):
    async with app.state.pool.connection() as conn:
        await conn.execute("SELECT 1")


app = create_app(SERVICE, "Market — Dashboard API", startup, shutdown, readiness)

READ_ALL = ("admin", "catalog_manager", "analyst", "logistics")


async def _stock_section(app) -> dict:
    """Stock restant lu via l'API Stock ; noms via l'API GraphQL du Catalogue ; vitesse de vente calculée par Spark."""
    try:
        r = await app.state.inventory.request("GET", "/v1/inventory")
        r.raise_for_status()
        levels = r.json()
    except Exception as exc:
        log.warning("stock_unavailable", extra={"error": str(exc)})
        return {"available": False, "stockout_rate_pct": None, "critical_products": None, "watch": []}
    total = len(levels) or 1
    zero = sum(1 for l in levels if l["quantity"] == 0)
    watch = sorted((l for l in levels if l["quantity"] <= WATCH_QTY), key=lambda l: l["quantity"])[:6]
    ids = [w["product_id"] for w in watch]
    names, velocity = {}, {}
    if ids:
        try:
            g = await app.state.catalog.request("POST", "/graphql", json={"query": "query($ids:[Int!]!){ productsByIds(ids:$ids){ productId name } }", "variables": {"ids": ids}})
            names = {p["productId"]: p["name"] for p in g.json()["data"]["productsByIds"]}
        except Exception:
            pass
        async with app.state.pool.connection() as conn:
            cur = await conn.execute("SELECT product_id, units_5m, minutes_to_stockout FROM analytics.product_velocity WHERE product_id = ANY(%s) AND window_end > now() - interval '15 minutes'", (ids,))
            velocity = {r["product_id"]: r for r in await cur.fetchall()}
    items = []
    for w in watch:
        v = velocity.get(w["product_id"])
        eta = float(v["minutes_to_stockout"]) if v and v["minutes_to_stockout"] is not None else None
        status = "critique" if (w["quantity"] <= CRITICAL_QTY or (eta is not None and eta <= 30)) else ("attention" if w["quantity"] <= ATTENTION_QTY else "surveillance")
        items.append({"product_id": w["product_id"], "name": names.get(w["product_id"], f"Produit #{w['product_id']}"), "quantity": w["quantity"],
                      "sales_per_hour": v["units_5m"] * 12 if v else None, "minutes_to_stockout": eta, "status": status})
    critical = sum(1 for i in items if i["status"] == "critique")       # quantité très basse OU rupture prévue dans moins de 30 min
    return {"available": True, "stockout_rate_pct": round(100.0 * zero / total, 1), "critical_products": critical, "watch": items}


@app.get("/v1/dashboard/summary", tags=["dashboard"])
async def summary(request: Request, _=require_roles(*READ_ALL)):
    """Chiffres du jour (fenêtres Spark), graphique heure par heure, produits en tension de stock."""
    async with request.app.state.pool.connection() as conn:
        cur = await conn.execute(
            "SELECT COALESCE(sum(orders),0)::int AS orders, COALESCE(sum(paid_orders),0)::int AS paid, COALESCE(sum(failed_payments),0)::int AS failed, "
            "COALESCE(sum(revenue_cents),0)::bigint AS revenue, COALESCE(sum(page_views),0)::int AS page_views, COALESCE(sum(add_to_cart),0)::int AS add_to_cart, "
            "max(updated_at) AS last_update FROM analytics.kpi_window "
            "WHERE window_start >= date_trunc('day', now() AT TIME ZONE %s) AT TIME ZONE %s", (TZ, TZ))
        today = await cur.fetchone()
        cur = await conn.execute(
            "SELECT to_char(date_trunc('hour', window_start AT TIME ZONE %s), 'HH24') AS hour, sum(orders)::int AS orders FROM analytics.kpi_window "
            "WHERE window_start >= now() - interval '12 hours' GROUP BY 1 ORDER BY min(window_start)", (TZ,))
        hourly = await cur.fetchall()
    stock = await _stock_section(request.app)
    paid = today["paid"]
    return {
        "orders_today": today["orders"], "revenue_cents": today["revenue"], "paid_orders": paid, "failed_payments": today["failed"],
        "avg_basket_cents": round(today["revenue"] / paid) if paid else 0, "page_views": today["page_views"], "add_to_cart": today["add_to_cart"],
        "stockout_rate_pct": stock["stockout_rate_pct"], "critical_products": stock["critical_products"],
        "hourly_orders": [{"hour": f"{h['hour']}h", "orders": h["orders"]} for h in hourly],
        "stock_watch": stock["watch"], "stock_available": stock["available"],
        "last_stream_update": today["last_update"].isoformat() if today["last_update"] else None,
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
    }


async def _alert_names(app, rows: list[dict]) -> tuple[dict, dict]:
    """Noms lisibles : produits (Catalogue, GraphQL) et entrepôts (API Stock). Si une source est indisponible, on garde les numéros."""
    pids = sorted({int(r["entity_id"]) for r in rows if r["alert_type"] == "stock_out_imminent" and str(r["entity_id"]).isdigit()})
    products, warehouses = {}, {}
    if pids:
        try:
            g = await app.state.catalog.request("POST", "/graphql", json={"query": "query($ids:[Int!]!){ productsByIds(ids:$ids){ productId name } }", "variables": {"ids": pids}})
            products = {p["productId"]: p["name"] for p in g.json()["data"]["productsByIds"]}
        except Exception:
            pass
    if any(r["alert_type"] == "warehouse_saturation" for r in rows):
        try:
            w = await app.state.inventory.request("GET", "/v1/warehouses")
            warehouses = {x["id"]: x["name"] for x in w.json() if isinstance(x, dict) and "id" in x and "name" in x}
        except Exception:
            pass
    return products, warehouses


async def _warehouse_products(app, warehouse_id: int) -> dict:
    """Contenu d'un entrepôt : produits les plus nombreux (ce qui le remplit) et les plus bas (prochaines ruptures), avec leur nom."""
    try:
        r = await app.state.inventory.request("GET", f"/v1/warehouses/{warehouse_id}/stock")
        r.raise_for_status()
        rows = r.json()
        top, low = rows[:3], sorted(rows, key=lambda x: x["quantity"])[:3]
        ids = sorted({x["product_id"] for x in top + low})
        g = await app.state.catalog.request("POST", "/graphql", json={"query": "query($ids:[Int!]!){ productsByIds(ids:$ids){ productId name } }", "variables": {"ids": ids}})
        names = {p["productId"]: p["name"] for p in g.json()["data"]["productsByIds"]}
        fmt = lambda xs: [{"product_id": x["product_id"], "name": names.get(x["product_id"], f"Produit #{x['product_id']}"), "quantity": x["quantity"]} for x in xs]  # noqa: E731
        return {"top": fmt(top), "low": fmt(low)}
    except Exception:
        return {}


@app.get("/v1/dashboard/alerts", tags=["dashboard"])
async def alerts(request: Request, limit: int = Query(10, ge=1, le=100), _=require_roles(*READ_ALL)):
    """Une ligne par alerte ACTIVE (type + entité) : la plus récente, avec le nombre de fois où elle a été levée et depuis quand.
    Spark lève la même alerte à chaque créneau de 5 min tant que la condition dure ; on les regroupe ici pour l'affichage."""
    async with request.app.state.pool.connection() as conn:
        cur = await conn.execute(
            "SELECT * FROM (SELECT DISTINCT ON (alert_type, entity_id) id, alert_type, severity, entity_id, title, details, event_time, raised_at, "
            "EXTRACT(EPOCH FROM now() - raised_at)::int AS age_seconds, "
            "count(*) OVER (PARTITION BY alert_type, entity_id) AS occurrences, "
            "EXTRACT(EPOCH FROM now() - min(raised_at) OVER (PARTITION BY alert_type, entity_id))::int AS since_seconds "
            "FROM analytics.alerts ORDER BY alert_type, entity_id, raised_at DESC) latest ORDER BY raised_at DESC LIMIT %s", (limit,))
        rows = await cur.fetchall()
    products, warehouses = await _alert_names(request.app, rows)
    out = []
    for r in rows:
        title = r["title"]
        if r["alert_type"] == "stock_out_imminent" and str(r["entity_id"]).isdigit() and int(r["entity_id"]) in products:
            title = title.rsplit(" — ", 1)[0] + f" — {products[int(r['entity_id'])]}"
        elif r["alert_type"] == "warehouse_saturation" and str(r["entity_id"]).isdigit() and int(r["entity_id"]) in warehouses:
            title = title.replace(f"Entrepôt {r['entity_id']}", warehouses[int(r["entity_id"])], 1)
        extra = {"warehouse_products": await _warehouse_products(request.app, int(r["entity_id"]))} if r["alert_type"] == "warehouse_saturation" and str(r["entity_id"]).isdigit() else {}
        out.append({**r, **extra, "title": title, "event_time": r["event_time"].isoformat(), "raised_at": r["raised_at"].isoformat()})
    return out


@app.get("/v1/dashboard/observability", tags=["dashboard"])
async def observability(request: Request, _=require_roles("admin", "analyst")):
    """Santé de chaque service d'après les métriques Prometheus (latence p95, taux de 5xx, up) + alertes Prometheus actives."""
    at, cached = request.app.state.obs_cache
    if cached is not None and time.monotonic() - at < 2.0:
        return cached
    health, firing = await asyncio.gather(prom.platform_health(request.app.state.prometheus), prom.firing_alerts(request.app.state.prometheus))
    out = {**health, "prometheus_alerts": firing}
    request.app.state.obs_cache = (time.monotonic(), out)
    return out


@app.get("/v1/dashboard/lakehouse", tags=["dashboard"])
async def lakehouse(request: Request, _=require_roles("admin", "analyst", "logistics")):
    """Catalogue de données du lac, dernier rapport qualité et taux de remplissage calculé en streaming."""
    async with request.app.state.pool.connection() as conn:
        cur = await conn.execute("SELECT dataset, zone, format, location, source, owner, description, row_count, delta_version, upstream, quality_score, last_updated "
                                 "FROM analytics.dataset_catalog ORDER BY array_position(ARRAY['raw','staging','curated','consumption'], zone), dataset")
        datasets = await cur.fetchall()
        cur = await conn.execute("SELECT dataset, rule, checked, failed, pass_rate, run_at FROM analytics.quality_report "
                                 "WHERE run_id = (SELECT run_id FROM analytics.quality_report ORDER BY run_at DESC LIMIT 1) ORDER BY dataset, rule")
        quality = await cur.fetchall()
        cur = await conn.execute("SELECT warehouse_id, units, capacity, fill_pct, window_end FROM analytics.warehouse_fill ORDER BY warehouse_id")
        fill = await cur.fetchall()
    conv = lambda rows: [{k: (v.isoformat() if hasattr(v, "isoformat") else (float(v) if k in ("pass_rate", "quality_score", "fill_pct") and v is not None else v)) for k, v in r.items()} for r in rows]  # noqa: E731
    return {"datasets": conv(datasets), "quality": conv(quality), "warehouse_fill": conv(fill)}
