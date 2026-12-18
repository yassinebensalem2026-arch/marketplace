import logging

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse

from market_common.app import ApiError
from market_common.security import require_roles
from prometheus_client import Counter

from . import repository as repo
from .schemas import (ConfirmOut, ProductStock, ReleaseOut, ReservationOut, ReservationRequest, StockLevel, StockUpdate,
                      WarehouseOut, WarehouseStock)
from .settings import SATURATION_THRESHOLD_PCT

log = logging.getLogger("inventory")
router = APIRouter()
RESERVATIONS = Counter("stock_reservations_total", "Réservations de stock", ["result"])
COMPENSATIONS = Counter("stock_releases_total", "Stock rendu (compensation Saga)", ["result"])

READ = ("admin", "analyst", "logistics", "catalog_manager", "service_account")


@router.post("/v1/inventory/reservations", response_model=ReservationOut, status_code=201, tags=["reservations"])
async def reserve(body: ReservationRequest, request: Request, _=require_roles("service_account", "admin")):
    try:
        async with request.app.state.pool.connection() as conn:
            async with conn.transaction():
                lines, duplicate = await repo.reserve(conn, body.order_id, [l.model_dump() for l in body.lines])
    except repo.InsufficientStock as exc:
        RESERVATIONS.labels("insufficient").inc()
        raise ApiError(409, "insufficient_stock", f"Stock insuffisant pour le produit {exc.product_id}",
                       product_id=exc.product_id, requested=exc.requested, available=exc.available)
    except repo.ReservationConflict as exc:
        raise ApiError(409, "reservation_released", str(exc))
    RESERVATIONS.labels("duplicate" if duplicate else "reserved").inc()
    out = ReservationOut(order_id=body.order_id, status="reserved", lines=lines, duplicate=duplicate)
    return JSONResponse(out.model_dump(), status_code=200 if duplicate else 201)


@router.post("/v1/inventory/reservations/{order_id}/release", response_model=ReleaseOut, tags=["reservations"])
async def release(order_id: int, request: Request, _=require_roles("service_account", "admin")):
    try:
        async with request.app.state.pool.connection() as conn:
            async with conn.transaction():
                released = await repo.release(conn, order_id)
    except repo.ReservationConflict as exc:
        raise ApiError(409, "already_confirmed", str(exc))
    COMPENSATIONS.labels("released" if released else "noop").inc()
    log.info("stock_released", extra={"order_id": order_id, "released": released})
    return ReleaseOut(order_id=order_id, released=released)


@router.post("/v1/inventory/reservations/{order_id}/confirm", response_model=ConfirmOut, tags=["reservations"])
async def confirm(order_id: int, request: Request, _=require_roles("service_account", "admin")):
    async with request.app.state.pool.connection() as conn:
        async with conn.transaction():
            ok = await repo.confirm(conn, order_id)
    return ConfirmOut(order_id=order_id, confirmed=ok)


@router.get("/v1/inventory", response_model=list[StockLevel], tags=["inventory"])
async def list_stock(request: Request, product_ids: str | None = Query(None, description="ids séparés par des virgules"),
                     max_quantity: int | None = Query(None, ge=0), _=require_roles(*READ)):
    try:
        ids = [int(x) for x in product_ids.split(",") if x] if product_ids else None
    except ValueError:
        raise ApiError(422, "validation_error", "product_ids doit être une liste d'entiers")
    async with request.app.state.pool.connection() as conn:
        return [StockLevel(**r) for r in await repo.totals(conn, ids, max_quantity)]


@router.get("/v1/inventory/{product_id}", response_model=ProductStock, tags=["inventory"])
async def get_product(product_id: int, request: Request, _=require_roles(*READ)):
    async with request.app.state.pool.connection() as conn:
        rows, ever = await repo.product_detail(conn, product_id)
    if not rows:
        raise ApiError(404, "product_not_found", "Aucun stock pour ce produit")
    return ProductStock(product_id=product_id, quantity=sum(r["quantity"] for r in rows), ever_reserved=ever,
                        warehouses=[WarehouseStock(warehouse_id=r["warehouse_id"], quantity=r["quantity"]) for r in rows])


@router.put("/v1/inventory/{product_id}", response_model=StockLevel, tags=["inventory"])
async def put_stock(product_id: int, body: StockUpdate, request: Request, principal=require_roles("admin", "logistics", "service_account")):
    try:
        async with request.app.state.pool.connection() as conn:
            async with conn.transaction():
                change = await repo.set_quantity(conn, product_id, body.warehouse_id, body.quantity)
    except LookupError:
        raise ApiError(404, "warehouse_not_found", "Entrepôt inconnu")
    log.info("stock_updated", extra={"user": principal.sub, "action": "put_stock", **change})
    async with request.app.state.pool.connection() as conn:
        total = (await repo.totals(conn, [product_id]))[0]
    return StockLevel(**total)


@router.delete("/v1/inventory/{product_id}", status_code=204, tags=["inventory"])
async def delete_stock(product_id: int, request: Request, _=require_roles("admin", "service_account")):
    async with request.app.state.pool.connection() as conn:
        async with conn.transaction():
            result = await repo.delete_product(conn, product_id)
    if result == "ordered":
        raise ApiError(409, "product_already_ordered", "Produit déjà commandé : archivez-le au lieu de le supprimer")
    if result == "absent":
        raise ApiError(404, "product_not_found", "Aucun stock pour ce produit")


@router.get("/v1/warehouses/{warehouse_id}/stock", tags=["warehouses"])
async def warehouse_stock(warehouse_id: int, request: Request, _=require_roles("admin", "analyst", "logistics", "service_account")):
    """Produits stockés dans un entrepôt, du plus rempli au plus bas : [{product_id, quantity}]."""
    async with request.app.state.pool.connection() as conn:
        cur = await conn.execute("SELECT product_id, quantity FROM inventory.stock WHERE warehouse_id = %s ORDER BY quantity DESC, product_id", (warehouse_id,))
        rows = await cur.fetchall()
    if not rows:
        raise ApiError(404, "warehouse_not_found", "Aucun stock pour cet entrepôt")
    return rows


@router.get("/v1/warehouses", response_model=list[WarehouseOut], tags=["warehouses"])
async def list_warehouses(request: Request, _=require_roles("admin", "analyst", "logistics", "service_account")):
    async with request.app.state.pool.connection() as conn:
        rows = await repo.warehouses(conn)
    out = []
    for r in rows:
        pct = round(100.0 * r["used_units"] / r["capacity_units"], 1)
        out.append(WarehouseOut(id=r["id"], name=r["name"], capacity_units=r["capacity_units"], used_units=r["used_units"],
                                fill_rate_pct=pct, status="saturation_proche" if pct > SATURATION_THRESHOLD_PCT else "normal"))
    return out
