from fastapi import APIRouter, Header, Query, Request
from fastapi.responses import JSONResponse

from market_common.app import ApiError
from market_common.config import env
from market_common.security import require_roles

from . import repository as repo
from . import service
from .schemas import OrderCreate, OrderLineOut, OrderOut

SHOP_CUSTOMER_ID = int(env("SHOP_CUSTOMER_ID", "1"))
router = APIRouter()


def to_out(row: dict) -> OrderOut:
    lines = [OrderLineOut(**l) for l in row["lines"]] if row.get("lines") is not None else None
    return OrderOut(id=row["id"], ref=f"#{row['id']}", customer_id=row["customer_id"], customer_name=row.get("customer_name"),
                    status=row["status"], total_cents=row["total_cents"], failure_reason=row.get("failure_reason"),
                    created_at=row["created_at"], lines=lines)


@router.post("/v1/orders", response_model=OrderOut, status_code=201, tags=["orders"])
async def create_order(body: OrderCreate, request: Request, idempotency_key: str | None = Header(default=None, alias="Idempotency-Key", max_length=100),
                       principal=require_roles("admin", "service_account", "customer")):
    customer_id = body.customer_id
    if not principal.has_any("admin", "service_account"):
        customer_id = SHOP_CUSTOMER_ID       # un client de la boutique commande uniquement pour son propre compte (démo : client n°1)
    order, created = await service.place_order(request.app, customer_id, [l.model_dump() for l in body.lines], idempotency_key)
    out = to_out(order)
    return JSONResponse(out.model_dump(mode="json"), status_code=201 if created else 200)


@router.get("/v1/orders", response_model=list[OrderOut], tags=["orders"])
async def list_orders(request: Request, limit: int = Query(20, ge=1, le=200), status: str | None = None, customer_id: int | None = None,
                      days: int | None = Query(None, ge=1, le=365),
                      principal=require_roles("admin", "analyst", "logistics", "service_account", "customer")):
    if not principal.has_any("admin", "analyst", "logistics", "service_account"):
        customer_id = SHOP_CUSTOMER_ID       # un client ne voit que ses propres commandes
        days = days or 30                    # ... des 30 derniers jours par défaut (partitions + index (customer_id, created_at))
    async with request.app.state.pool.connection() as conn:
        return [to_out(r) for r in await repo.list_orders(conn, limit, status, customer_id, days)]


@router.get("/v1/orders/{order_id}", response_model=OrderOut, tags=["orders"])
async def get_order(order_id: int, request: Request, _=require_roles("admin", "analyst", "logistics", "service_account")):
    async with request.app.state.pool.connection() as conn:
        row = await repo.get_order(conn, order_id)
    if not row:
        raise ApiError(404, "order_not_found", "Commande introuvable")
    return to_out(row)
