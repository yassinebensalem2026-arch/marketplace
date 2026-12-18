"""Écritures idempotentes dans le schéma `analytics` de PostgreSQL (serving layer lu par dashboard-service).

Idempotence = clé naturelle + UPSERT : si un micro-batch est rejoué après un crash, le résultat est identique.
Avec les offsets Kafka du checkpoint (au moins une fois) cela donne un traitement « exactly-once » de bout en bout.
"""
import json
from datetime import datetime, timezone


def upsert_kpis(conn, rows: list[dict]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO analytics.kpi_window (window_start, window_end, orders, paid_orders, failed_payments, revenue_cents) "
            "VALUES (%(window_start)s, %(window_end)s, %(orders)s, %(paid_orders)s, %(failed_payments)s, %(revenue_cents)s) "
            "ON CONFLICT (window_start) DO UPDATE SET window_end = EXCLUDED.window_end, orders = EXCLUDED.orders, paid_orders = EXCLUDED.paid_orders, "
            "failed_payments = EXCLUDED.failed_payments, revenue_cents = EXCLUDED.revenue_cents, updated_at = now()", rows)


def upsert_clicks(conn, rows: list[dict]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO analytics.kpi_window (window_start, window_end, page_views, add_to_cart) "
            "VALUES (%(window_start)s, %(window_end)s, %(page_views)s, %(add_to_cart)s) "
            "ON CONFLICT (window_start) DO UPDATE SET page_views = EXCLUDED.page_views, add_to_cart = EXCLUDED.add_to_cart, updated_at = now()", rows)


def latest_velocity(rows: list[dict]) -> list[dict]:
    """Fenêtres glissantes : par produit, on garde la fenêtre qui se termine juste après le dernier événement
    (elle couvre les 5 minutes qui précèdent cet événement). Les fenêtres suivantes sont encore incomplètes."""
    by_product: dict[int, list[dict]] = {}
    for r in rows:
        by_product.setdefault(r["product_id"], []).append(r)
    out = []
    for product_id, rs in by_product.items():
        newest = max(r["last_event_time"] for r in rs)
        covering = [r for r in rs if r["window_end"] > newest]
        out.append(min(covering, key=lambda r: r["window_end"]) if covering else max(rs, key=lambda r: r["window_end"]))
    return out


def upsert_velocity(conn, rows: list[dict]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO analytics.product_velocity (product_id, quantity, units_5m, minutes_to_stockout, window_end) "
            "VALUES (%(product_id)s, %(quantity)s, %(units_window)s, %(minutes_to_stockout)s, %(window_end)s) "
            "ON CONFLICT (product_id) DO UPDATE SET quantity = EXCLUDED.quantity, units_5m = EXCLUDED.units_5m, "
            "minutes_to_stockout = EXCLUDED.minutes_to_stockout, window_end = EXCLUDED.window_end, updated_at = now() "
            "WHERE analytics.product_velocity.window_end <= EXCLUDED.window_end", rows)


def latest_by_warehouse(rows: list[dict]) -> list[dict]:
    best: dict[int, dict] = {}
    for r in rows:
        if r["warehouse_id"] not in best or r["window_end"] > best[r["warehouse_id"]]["window_end"]:
            best[r["warehouse_id"]] = r
    return list(best.values())


def upsert_warehouse_fill(conn, rows: list[dict]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO analytics.warehouse_fill (warehouse_id, units, capacity, fill_pct, window_end) "
            "VALUES (%(warehouse_id)s, %(units)s, %(capacity)s, %(fill_pct)s, %(window_end)s) "
            "ON CONFLICT (warehouse_id) DO UPDATE SET units = EXCLUDED.units, capacity = EXCLUDED.capacity, fill_pct = EXCLUDED.fill_pct, "
            "window_end = EXCLUDED.window_end, updated_at = now() WHERE analytics.warehouse_fill.window_end <= EXCLUDED.window_end", rows)


def insert_alerts(conn, alerts) -> list:
    """Insère les alertes ; renvoie uniquement les NOUVELLES (clé de déduplication inédite)."""
    new = []
    with conn.cursor() as cur:
        for a in alerts:
            cur.execute(
                "INSERT INTO analytics.alerts (dedupe_key, alert_type, severity, entity_id, title, details, event_time) "
                "VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s) ON CONFLICT (dedupe_key) DO NOTHING RETURNING id",
                (a.dedupe_key, a.alert_type, a.severity, a.entity_id, a.title, json.dumps(a.details, default=str), a.event_time))
            if cur.fetchone():
                new.append(a)
    return new


def aware(ts: datetime) -> datetime:
    """PySpark renvoie des datetime naïfs en heure LOCALE du driver : on les normalise en UTC (valable aussi pour un datetime déjà « aware »)."""
    return ts.astimezone(timezone.utc)


def rows_of(df) -> list[dict]:
    """DataFrame agrégé (petit) -> liste de dict avec les horodatages en UTC."""
    out = []
    for r in df.collect():
        d = r.asDict()
        out.append({k: (aware(v) if isinstance(v, datetime) else v) for k, v in d.items()})
    return out
