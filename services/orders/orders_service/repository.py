"""SQL du schéma orders. La table orders est partitionnée par mois (created_at) : toute lecture par id passe par l'index de chaque partition."""
from psycopg.errors import UniqueViolation

from market_common.outbox import enqueue

from .settings import TOPIC_DELIVERIES, TOPIC_ORDERS

PRODUCER = "orders-service"


async def customer(conn, customer_id: int):
    cur = await conn.execute("SELECT id, full_name FROM orders.customers WHERE id = %s", (customer_id,))
    return await cur.fetchone()


async def order_by_idempotency_key(conn, key: str):
    cur = await conn.execute("SELECT order_id FROM orders.idempotency_keys WHERE key = %s", (key,))
    row = await cur.fetchone()
    return row["order_id"] if row else None


async def insert_pending(conn, customer_id: int, lines: list[dict], total_cents: int, idempotency_key: str | None):
    """Commande + lignes (+ clé d'idempotence) dans UNE transaction : tout ou rien. Lève UniqueViolation si la clé existe déjà."""
    async with conn.transaction():
        cur = await conn.execute("INSERT INTO orders.orders (customer_id, status, total_cents) VALUES (%s, 'pending', %s) RETURNING id, created_at",
                                 (customer_id, total_cents))
        row = await cur.fetchone()
        for n, line in enumerate(lines, start=1):
            await conn.execute(
                "INSERT INTO orders.order_lines (order_id, order_created_at, line_no, product_id, quantity, unit_price_cents) VALUES (%s, %s, %s, %s, %s, %s)",
                (row["id"], row["created_at"], n, line["product_id"], line["quantity"], line["unit_price_cents"]))
        if idempotency_key:
            await conn.execute("INSERT INTO orders.idempotency_keys (key, order_id) VALUES (%s, %s)", (idempotency_key, row["id"]))
    return row["id"], row["created_at"]


async def get_order(conn, order_id: int, with_lines: bool = True):
    cur = await conn.execute(
        "SELECT o.id, o.customer_id, c.full_name AS customer_name, o.status, o.total_cents, o.failure_reason, o.created_at "
        "FROM orders.orders o JOIN orders.customers c ON c.id = o.customer_id WHERE o.id = %s", (order_id,))
    order = await cur.fetchone()
    if order and with_lines:
        cur = await conn.execute("SELECT product_id, quantity, unit_price_cents FROM orders.order_lines WHERE order_id = %s ORDER BY line_no", (order_id,))
        order["lines"] = await cur.fetchall()
    return order


async def list_orders(conn, limit: int, status: str | None, customer_id: int | None, days: int | None = None):
    sql = ("SELECT o.id, o.customer_id, c.full_name AS customer_name, o.status, o.total_cents, o.failure_reason, o.created_at "
           "FROM orders.orders o JOIN orders.customers c ON c.id = o.customer_id WHERE true")
    args: list = []
    if status:
        sql += " AND o.status = %s"
        args.append(status)
    if customer_id:
        sql += " AND o.customer_id = %s"
        args.append(customer_id)
    if days:
        sql += " AND o.created_at >= now() - make_interval(days => %s)"   # permet l'élagage des partitions + l'index (customer_id, created_at)
        args.append(days)
    cur = await conn.execute(sql + " ORDER BY o.created_at DESC LIMIT %s", args + [limit])
    return await cur.fetchall()


async def finish_order(conn, order_id: int, status: str, reason: str | None = None):
    """Passe la commande à son statut final ET écrit l'événement Kafka dans la même transaction (outbox)."""
    async with conn.transaction():
        cur = await conn.execute("UPDATE orders.orders SET status = %s, failure_reason = %s, updated_at = now() WHERE id = %s RETURNING customer_id, total_cents",
                                 (status, reason, order_id))
        row = await cur.fetchone()
        cur = await conn.execute("SELECT product_id, quantity, unit_price_cents FROM orders.order_lines WHERE order_id = %s ORDER BY line_no", (order_id,))
        lines = await cur.fetchall()
        event_type = {"paid": "order_paid", "payment_failed": "order_payment_failed", "rejected": "order_rejected"}[status]
        await enqueue(conn, "orders", TOPIC_ORDERS, str(order_id), event_type, {
            "order_id": order_id, "customer_id": row["customer_id"], "total_cents": row["total_cents"], "status": status,
            "failure_reason": reason, "lines": lines}, PRODUCER)


async def stuck_pending(conn, older_than_s: int):
    cur = await conn.execute("SELECT id FROM orders.orders WHERE status = 'pending' AND created_at < now() - make_interval(secs => %s) LIMIT 100", (older_than_s,))
    return [r["id"] for r in await cur.fetchall()]


async def advance_fulfilment(conn, from_status: str, to_status: str, min_age_s: int, limit: int = 200) -> int:
    """Simulation de la préparation / livraison : paid -> preparing -> delivered, avec un événement sur market.deliveries."""
    async with conn.transaction():
        cur = await conn.execute(
            "UPDATE orders.orders SET status = %s, updated_at = now() WHERE (id, created_at) IN ("
            " SELECT id, created_at FROM orders.orders WHERE status = %s AND updated_at < now() - make_interval(secs => %s) "
            " AND created_at > now() - interval '30 minutes' ORDER BY created_at LIMIT %s) RETURNING id, customer_id",
            (to_status, from_status, min_age_s, limit))
        rows = await cur.fetchall()
        for r in rows:
            await enqueue(conn, "orders", TOPIC_DELIVERIES, str(r["id"]), "delivery_status_changed",
                          {"order_id": r["id"], "customer_id": r["customer_id"], "status": to_status}, PRODUCER)
    return len(rows)


__all__ = ["UniqueViolation"]
