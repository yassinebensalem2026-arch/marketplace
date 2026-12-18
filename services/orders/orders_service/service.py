"""Orchestration de la Saga de commande.

  1. Catalogue  : prix des produits (lecture)
  2. Orders     : commande « pending » + lignes (transaction locale tout-ou-rien)
  3. Stock      : réservation atomique (idempotente par order_id)
  4. Paiement   : encaissement (idempotent par order_id)
  5a. accepté   -> confirmer la réservation, statut « paid »
  5b. refusé    -> COMPENSATION : rendre le stock, statut « payment_failed »
"""
import logging

from prometheus_client import Counter

from market_common.app import ApiError
from market_common.resilience import DownstreamError

from . import repository as repo

log = logging.getLogger("saga")
ORDERS = Counter("orders_total", "Commandes par statut final", ["status"])
COMPENSATIONS = Counter("saga_compensations_total", "Compensations de la Saga", ["reason"])

CATALOG_QUERY = "query($ids:[Int!]!){ productsByIds(ids:$ids){ productId priceCents status } }"


async def fetch_prices(catalog, product_ids: list[int]) -> dict[int, int]:
    try:
        r = await catalog.request("POST", "/graphql", json={"query": CATALOG_QUERY, "variables": {"ids": product_ids}})
    except DownstreamError as exc:
        raise ApiError(503, "catalog_unavailable", f"Catalogue indisponible ({exc.reason})")
    if r.status_code != 200 or "errors" in r.json():
        raise ApiError(502, "catalog_error", "Réponse invalide du catalogue")
    prices = {p["productId"]: p["priceCents"] for p in r.json()["data"]["productsByIds"] if p["status"] == "active"}
    missing = [i for i in product_ids if i not in prices]
    if missing:
        raise ApiError(422, "product_unavailable", f"Produit(s) inconnu(s) ou archivé(s) : {missing}", product_ids=missing)
    return prices


async def place_order(app, customer_id: int, raw_lines: list[dict], idempotency_key: str | None) -> tuple[dict, bool]:
    """Renvoie (commande, créée?). `créée? = False` si la même demande (Idempotency-Key) avait déjà été traitée."""
    pool, c = app.state.pool, app.state.clients

    async with pool.connection() as conn:
        if idempotency_key:
            existing = await repo.order_by_idempotency_key(conn, idempotency_key)
            if existing:
                return await repo.get_order(conn, existing), False
        if await repo.customer(conn, customer_id) is None:
            raise ApiError(404, "customer_not_found", "Client inconnu")

    merged: dict[int, int] = {}
    for l in raw_lines:
        merged[l["product_id"]] = merged.get(l["product_id"], 0) + l["quantity"]
    prices = await fetch_prices(c["catalog"], sorted(merged))
    lines = [{"product_id": p, "quantity": q, "unit_price_cents": prices[p]} for p, q in sorted(merged.items())]
    total = sum(l["quantity"] * l["unit_price_cents"] for l in lines)

    async with pool.connection() as conn:
        try:
            order_id, _ = await repo.insert_pending(conn, customer_id, lines, total, idempotency_key)
        except repo.UniqueViolation:                     # deux requêtes simultanées avec la même clé : on renvoie la première
            return await repo.get_order(conn, await repo.order_by_idempotency_key(conn, idempotency_key)), False
    log.info("saga_started", extra={"order_id": order_id, "total_cents": total})

    async def finish(status, reason=None):
        async with pool.connection() as conn:
            await repo.finish_order(conn, order_id, status, reason)
        ORDERS.labels(status).inc()

    async def release_stock(reason):
        COMPENSATIONS.labels(reason).inc()
        try:
            await c["inventory"].request("POST", f"/v1/inventory/reservations/{order_id}/release")
            log.warning("saga_compensation", extra={"order_id": order_id, "reason": reason, "step": "release_stock"})
        except DownstreamError as exc:     # le balayeur de commandes bloquées retentera (la libération est idempotente)
            log.error("saga_compensation_failed", extra={"order_id": order_id, "error": str(exc)})

    # --- étape 3 : réservation du stock
    try:
        r = await c["inventory"].request("POST", "/v1/inventory/reservations", json={"order_id": order_id, "lines": [
            {"product_id": l["product_id"], "quantity": l["quantity"]} for l in lines]})
    except DownstreamError as exc:
        await finish("rejected", "inventory_unavailable")
        raise ApiError(503, "inventory_unavailable", f"Service Stock indisponible ({exc.reason})", order_id=order_id)
    if r.status_code == 409:
        body = r.json()
        await finish("rejected", f"insufficient_stock:{body.get('product_id')}")
        raise ApiError(409, "insufficient_stock", body.get("message", "Stock insuffisant"), order_id=order_id, product_id=body.get("product_id"))
    if r.status_code >= 400:
        await finish("rejected", f"inventory_error:{r.status_code}")
        raise ApiError(502, "inventory_error", "Réservation impossible", order_id=order_id)

    # --- étape 4 : paiement
    try:
        p = await c["payments"].request("POST", "/v1/payments", json={"order_id": order_id, "amount_cents": total})
    except DownstreamError as exc:
        await release_stock("payment_unavailable")
        await finish("payment_failed", "payment_unavailable")
        raise ApiError(503, "payment_unavailable", f"Service Paiement indisponible ({exc.reason})", order_id=order_id)
    decision = p.json() if p.status_code in (200, 201) else {"status": "refused", "reason": f"payment_error:{p.status_code}"}

    if decision["status"] == "approved":
        try:
            await c["inventory"].request("POST", f"/v1/inventory/reservations/{order_id}/confirm")
        except DownstreamError:
            log.warning("confirm_reservation_failed", extra={"order_id": order_id})     # la réservation vaut engagement ; non bloquant
        await finish("paid")
    else:
        await release_stock("payment_refused")           # <- compensation de la Saga
        await finish("payment_failed", decision.get("reason"))

    async with pool.connection() as conn:
        return await repo.get_order(conn, order_id), True


async def recover_stuck_orders(app, older_than_s: int = 60) -> int:
    """Balayeur : une commande restée « pending » (crash du service au milieu de la Saga) est annulée et son stock rendu."""
    pool, inventory = app.state.pool, app.state.clients["inventory"]
    async with pool.connection() as conn:
        ids = await repo.stuck_pending(conn, older_than_s)
    done = 0
    for order_id in ids:
        try:
            await inventory.request("POST", f"/v1/inventory/reservations/{order_id}/release")
        except DownstreamError:
            continue
        async with pool.connection() as conn:
            await repo.finish_order(conn, order_id, "rejected", "recovered_after_timeout")
        ORDERS.labels("rejected").inc()
        COMPENSATIONS.labels("stuck_order").inc()
        log.warning("saga_recovered", extra={"order_id": order_id})
        done += 1
    return done
