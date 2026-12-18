"""SQL du schéma inventory. Toute modification de stock et son événement partent dans UNE transaction."""
from market_common.outbox import enqueue

from .settings import TOPIC_STOCK

PRODUCER = "inventory-service"


class InsufficientStock(Exception):
    def __init__(self, product_id: int, requested: int, available: int):
        super().__init__(f"stock insuffisant pour {product_id}")
        self.product_id, self.requested, self.available = product_id, requested, available


class ReservationConflict(Exception):
    pass


async def totals(conn, product_ids: list[int] | None = None, max_quantity: int | None = None):
    sql, args = "SELECT product_id, sum(quantity)::int AS quantity FROM inventory.stock", []
    if product_ids:
        sql += " WHERE product_id = ANY(%s)"
        args.append(product_ids)
    sql += " GROUP BY product_id"
    if max_quantity is not None:
        sql += " HAVING sum(quantity) <= %s"
        args.append(max_quantity)
    cur = await conn.execute(sql + " ORDER BY product_id", args)
    return await cur.fetchall()


async def product_detail(conn, product_id: int):
    cur = await conn.execute("SELECT warehouse_id, quantity FROM inventory.stock WHERE product_id = %s ORDER BY warehouse_id", (product_id,))
    rows = await cur.fetchall()
    cur = await conn.execute("SELECT EXISTS (SELECT 1 FROM inventory.reservations WHERE product_id = %s) AS r", (product_id,))
    return rows, (await cur.fetchone())["r"]


async def warehouses(conn):
    cur = await conn.execute(
        "SELECT w.id, w.name, w.capacity_units, COALESCE(sum(s.quantity), 0)::int AS used_units "
        "FROM inventory.warehouses w LEFT JOIN inventory.stock s ON s.warehouse_id = w.id GROUP BY w.id ORDER BY w.id")
    return await cur.fetchall()


async def _warehouse_load(conn, warehouse_ids: list[int]) -> dict[int, tuple[int, int]]:
    cur = await conn.execute(
        "SELECT w.id, w.capacity_units, COALESCE(sum(s.quantity), 0)::int AS used FROM inventory.warehouses w "
        "LEFT JOIN inventory.stock s ON s.warehouse_id = w.id WHERE w.id = ANY(%s) GROUP BY w.id", (warehouse_ids,))
    return {r["id"]: (r["used"], r["capacity_units"]) for r in await cur.fetchall()}


async def _emit(conn, changes: list[dict], order_id: int | None = None):
    """changes : [{product_id, warehouse_id, delta, quantity_after, reason}] -> événements stock_changed (clé = warehouse_id)."""
    load = await _warehouse_load(conn, sorted({c["warehouse_id"] for c in changes}))
    for c in changes:
        units, capacity = load[c["warehouse_id"]]
        payload = {**c, "order_id": order_id, "warehouse_units": units, "warehouse_capacity": capacity}
        await enqueue(conn, "inventory", TOPIC_STOCK, str(c["warehouse_id"]), "stock_changed", payload, PRODUCER)


async def set_quantity(conn, product_id: int, warehouse_id: int, quantity: int) -> dict:
    cur = await conn.execute("SELECT 1 FROM inventory.warehouses WHERE id = %s", (warehouse_id,))
    if await cur.fetchone() is None:
        raise LookupError("warehouse")
    cur = await conn.execute("SELECT quantity FROM inventory.stock WHERE product_id = %s AND warehouse_id = %s FOR UPDATE", (product_id, warehouse_id))
    old = await cur.fetchone()
    before = old["quantity"] if old else 0
    await conn.execute(
        "INSERT INTO inventory.stock (product_id, warehouse_id, quantity) VALUES (%s, %s, %s) "
        "ON CONFLICT (product_id, warehouse_id) DO UPDATE SET quantity = EXCLUDED.quantity, updated_at = now()",
        (product_id, warehouse_id, quantity))
    change = {"product_id": product_id, "warehouse_id": warehouse_id, "delta": quantity - before, "quantity_after": quantity, "reason": "adjusted"}
    await _emit(conn, [change])
    return change


async def delete_product(conn, product_id: int) -> str:
    """'deleted' | 'ordered' (déjà commandé : on archive côté catalogue, on ne supprime pas) | 'absent'"""
    detail, ever = await product_detail(conn, product_id)
    if ever:
        return "ordered"
    if not detail:
        return "absent"
    await conn.execute("DELETE FROM inventory.stock WHERE product_id = %s", (product_id,))
    return "deleted"


async def reserve(conn, order_id: int, lines: list[dict]) -> tuple[list[dict], bool]:
    """Réservation atomique (tout ou rien) et idempotente par order_id. Renvoie (lignes réservées, doublon?)."""
    cur = await conn.execute("SELECT product_id, warehouse_id, quantity, status FROM inventory.reservations WHERE order_id = %s ORDER BY product_id, warehouse_id", (order_id,))
    existing = await cur.fetchall()
    if existing:
        if all(r["status"] == "released" for r in existing):
            raise ReservationConflict("réservation déjà annulée pour cette commande")
        return [dict(r) for r in existing], True

    wanted: dict[int, int] = {}
    for line in lines:                                   # fusionne les lignes qui visent le même produit
        wanted[line["product_id"]] = wanted.get(line["product_id"], 0) + line["quantity"]

    changes, reserved = [], []
    for product_id in sorted(wanted):                    # ordre stable : évite les deadlocks entre commandes concurrentes
        need = wanted[product_id]
        cur = await conn.execute("SELECT warehouse_id, quantity FROM inventory.stock WHERE product_id = %s AND quantity > 0 ORDER BY warehouse_id FOR UPDATE", (product_id,))
        rows = sorted(await cur.fetchall(), key=lambda r: -r["quantity"])
        available = sum(r["quantity"] for r in rows)
        if available < need:
            raise InsufficientStock(product_id, need, available)      # la transaction est annulée par l'appelant
        for r in rows:
            take = min(need, r["quantity"])
            if take == 0:
                continue
            await conn.execute("UPDATE inventory.stock SET quantity = quantity - %s, updated_at = now() WHERE product_id = %s AND warehouse_id = %s",
                               (take, product_id, r["warehouse_id"]))
            await conn.execute("INSERT INTO inventory.reservations (order_id, product_id, warehouse_id, quantity, status) VALUES (%s, %s, %s, %s, 'reserved')",
                               (order_id, product_id, r["warehouse_id"], take))
            changes.append({"product_id": product_id, "warehouse_id": r["warehouse_id"], "delta": -take, "quantity_after": r["quantity"] - take, "reason": "reserved"})
            reserved.append({"product_id": product_id, "warehouse_id": r["warehouse_id"], "quantity": take, "status": "reserved"})
            need -= take
            if need == 0:
                break
    await _emit(conn, changes, order_id)
    return reserved, False


async def release(conn, order_id: int) -> bool:
    """Compensation de la Saga : rend le stock réservé. Idempotent (déjà rendu = no-op)."""
    cur = await conn.execute("SELECT product_id, warehouse_id, quantity, status FROM inventory.reservations WHERE order_id = %s ORDER BY product_id, warehouse_id FOR UPDATE", (order_id,))
    rows = await cur.fetchall()
    if any(r["status"] == "confirmed" for r in rows):
        raise ReservationConflict("réservation déjà confirmée (paiement accepté)")
    todo = [r for r in rows if r["status"] == "reserved"]
    if not todo:
        return False
    changes = []
    for r in todo:
        cur = await conn.execute("UPDATE inventory.stock SET quantity = quantity + %s, updated_at = now() WHERE product_id = %s AND warehouse_id = %s RETURNING quantity",
                                 (r["quantity"], r["product_id"], r["warehouse_id"]))
        after = (await cur.fetchone())["quantity"]
        changes.append({"product_id": r["product_id"], "warehouse_id": r["warehouse_id"], "delta": r["quantity"], "quantity_after": after, "reason": "released"})
    await conn.execute("UPDATE inventory.reservations SET status = 'released', updated_at = now() WHERE order_id = %s AND status = 'reserved'", (order_id,))
    await _emit(conn, changes, order_id)
    return True


async def confirm(conn, order_id: int) -> bool:
    cur = await conn.execute("UPDATE inventory.reservations SET status = 'confirmed', updated_at = now() WHERE order_id = %s AND status = 'reserved'", (order_id,))
    return cur.rowcount > 0
