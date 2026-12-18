"""Plateforme complète EN PROCESSUS : auth + stock + paiement + catalogue + commandes, branchés par ASGITransport.

Vrai PostgreSQL (un rôle par service), MongoDB simulé par mongomock, aucun réseau. Les appels inter-services
passent par les vrais ServiceClient (timeout, retry, circuit breaker, jeton de compte technique).
"""
import os
import random
from contextlib import AsyncExitStack

import httpx
import pytest
from httpx import ASGITransport

os.environ["MONGO_URL"] = "mongomock://"
os.environ["CATALOG_SEARCH_MODE"] = "regex"
os.environ["BREAKER_FAILURE_THRESHOLD"] = "5"
os.environ["FULFILMENT_ENABLED"] = "false"

from testsupport import dsn, running   # noqa: E402

from auth_service.main import app as auth_app            # noqa: E402
from catalog_service.main import app as catalog_app      # noqa: E402
from inventory_service.main import app as inventory_app  # noqa: E402
from orders_service.clients import build_clients         # noqa: E402
from orders_service.main import app as orders_app        # noqa: E402
from payments_service.main import CHAOS, app as payments_app  # noqa: E402
from market_common.resilience import ServiceClient, ServiceTokenProvider  # noqa: E402


class Platform:
    def __init__(self, bearer):
        self.bearer = bearer
        mk = lambda app, host: httpx.AsyncClient(transport=ASGITransport(app=app), base_url=f"http://{host}")  # noqa: E731
        self.orders, self.inventory, self.payments = mk(orders_app, "orders"), mk(inventory_app, "inventory"), mk(payments_app, "payments")
        self.catalog, self.auth = mk(catalog_app, "catalog"), mk(auth_app, "auth")

    async def make_product(self, price_cents: int, stock: int, warehouse: int = 2, category: str = "Audio") -> int:
        doc = catalog_app.state.repo.create({"name": f"Produit test {random.randint(0, 10**6)}", "category": category, "price_cents": price_cents,
                                             "description": "", "attributes": {}})
        r = await self.inventory.put(f"/v1/inventory/{doc['product_id']}", json={"warehouse_id": warehouse, "quantity": stock}, headers=self.bearer("admin"))
        assert r.status_code == 200, r.text
        return doc["product_id"]

    async def stock(self, pid: int) -> int:
        return (await self.inventory.get(f"/v1/inventory/{pid}", headers=self.bearer("admin"))).json()["quantity"]

    async def order(self, pid_qty: list[tuple[int, int]], customer_id: int = 1, key: str | None = None, role: str = "service_account"):
        headers = dict(self.bearer(role))
        if key:
            headers["Idempotency-Key"] = key
        return await self.orders.post("/v1/orders", headers=headers, json={"customer_id": customer_id, "lines": [{"product_id": p, "quantity": q} for p, q in pid_qty]})

    async def outbox(self, schema: str, order_id: int) -> list[dict]:
        pool = (orders_app if schema == "orders" else inventory_app).state.pool
        async with pool.connection() as conn:
            cur = await conn.execute(f"SELECT topic, payload FROM {schema}.outbox WHERE payload->'payload'->>'order_id' = %s ORDER BY id", (str(order_id),))
            return await cur.fetchall()


@pytest.fixture
async def platform(bearer):
    async with AsyncExitStack() as stack:
        await stack.enter_async_context(running(auth_app, dsn("auth")))
        await stack.enter_async_context(running(inventory_app, dsn("inventory")))
        await stack.enter_async_context(running(payments_app, dsn("payments")))
        await stack.enter_async_context(running(catalog_app))
        await stack.enter_async_context(running(orders_app, dsn("orders")))
        auth_t, inv_t, pay_t, cat_t = (ASGITransport(app=a) for a in (auth_app, inventory_app, payments_app, catalog_app))
        # branche les clients sortants sur les applications en processus
        await catalog_app.state.inventory.aclose()
        catalog_app.state.inventory = ServiceClient("catalog-service", "inventory", "http://inventory", ServiceTokenProvider("http://auth", "svc:catalog-api", "s-catalog", transport=auth_t),
                                                    retries=0, transport=inv_t)
        for c in orders_app.state.clients.values():
            await c.aclose()
        orders_app.state.clients = build_clients({"auth": auth_t, "catalog": cat_t, "inventory": inv_t, "payments": pay_t})
        # les product_id de test commencent très haut : pas de collision avec les 12 produits de la base de démonstration
        catalog_app.state.repo.counters.update_one({"_id": "product_id"}, {"$set": {"seq": random.randint(10**6, 10**8)}}, upsert=True)
        CHAOS.update(latency_ms=0, error_rate=0.0)
        yield Platform(bearer)
        CHAOS.update(latency_ms=0, error_rate=0.0)
