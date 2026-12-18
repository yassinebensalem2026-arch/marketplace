import asyncio
import json
import random

import httpx
import pytest
from httpx import ASGITransport

from testsupport import dsn, running

from inventory_service.main import app
from market_common.outbox import OutboxRelay


class FakeSender:
    def __init__(self):
        self.sent = []

    async def send(self, messages):
        self.sent.extend(messages)


def oid() -> int:
    return random.randint(10**9, 10**10)


@pytest.fixture
async def client():
    async with running(app, dsn("inventory")):
        async with httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://inventory") as c:
            yield c


async def make_product(client, bearer, pid, qty, warehouse=2):
    r = await client.put(f"/v1/inventory/{pid}", json={"warehouse_id": warehouse, "quantity": qty}, headers=bearer("logistics"))
    assert r.status_code == 200, r.text
    return r.json()


async def stock(client, bearer, pid) -> int:
    return (await client.get(f"/v1/inventory/{pid}", headers=bearer("analyst"))).json()["quantity"]


async def test_reservation_is_all_or_nothing(client, bearer):
    a, b = random.randint(10**6, 10**7), random.randint(10**6, 10**7)
    await make_product(client, bearer, a, 5)
    await make_product(client, bearer, b, 1)
    r = await client.post("/v1/inventory/reservations", headers=bearer("service_account"),
                          json={"order_id": oid(), "lines": [{"product_id": a, "quantity": 3}, {"product_id": b, "quantity": 2}]})
    assert r.status_code == 409 and r.json()["code"] == "insufficient_stock" and r.json()["product_id"] == b
    assert await stock(client, bearer, a) == 5          # la ligne A n'a PAS été réservée : transaction annulée
    assert await stock(client, bearer, b) == 1


async def test_reserve_is_idempotent_and_release_is_compensation(client, bearer):
    p, order = random.randint(10**6, 10**7), oid()
    await make_product(client, bearer, p, 10)
    body = {"order_id": order, "lines": [{"product_id": p, "quantity": 4}]}
    h = bearer("service_account")
    first = await client.post("/v1/inventory/reservations", headers=h, json=body)
    again = await client.post("/v1/inventory/reservations", headers=h, json=body)      # même demande rejouée
    assert first.status_code == 201 and again.status_code == 200 and again.json()["duplicate"] is True
    assert await stock(client, bearer, p) == 6           # réservé UNE seule fois
    rel = await client.post(f"/v1/inventory/reservations/{order}/release", headers=h)
    assert rel.json() == {"order_id": order, "released": True}
    assert await stock(client, bearer, p) == 10          # stock rendu
    assert (await client.post(f"/v1/inventory/reservations/{order}/release", headers=h)).json()["released"] is False
    assert (await client.post("/v1/inventory/reservations", headers=h, json=body)).status_code == 409   # réservation annulée : pas de ré-réservation


async def test_confirmed_reservation_cannot_be_released(client, bearer):
    p, order = random.randint(10**6, 10**7), oid()
    await make_product(client, bearer, p, 10)
    h = bearer("service_account")
    await client.post("/v1/inventory/reservations", headers=h, json={"order_id": order, "lines": [{"product_id": p, "quantity": 1}]})
    assert (await client.post(f"/v1/inventory/reservations/{order}/confirm", headers=h)).json()["confirmed"] is True
    r = await client.post(f"/v1/inventory/reservations/{order}/release", headers=h)
    assert r.status_code == 409 and r.json()["code"] == "already_confirmed"


async def test_concurrent_reservations_never_oversell(client, bearer):
    p = random.randint(10**6, 10**7)
    await make_product(client, bearer, p, 20)
    h = bearer("service_account")
    results = await asyncio.gather(*[
        client.post("/v1/inventory/reservations", headers=h, json={"order_id": oid() + i, "lines": [{"product_id": p, "quantity": 1}]})
        for i in range(30)])
    codes = [r.status_code for r in results]
    assert codes.count(201) == 20 and codes.count(409) == 10
    assert await stock(client, bearer, p) == 0           # jamais négatif (CHECK + FOR UPDATE)


async def test_rbac_matrix(client, bearer):
    body = {"order_id": oid(), "lines": [{"product_id": 1, "quantity": 1}]}
    assert (await client.post("/v1/inventory/reservations", json=body)).status_code == 401
    assert (await client.post("/v1/inventory/reservations", headers=bearer("analyst"), json=body)).status_code == 403
    assert (await client.put("/v1/inventory/1", headers=bearer("catalog_manager"), json={"warehouse_id": 1, "quantity": 5})).status_code == 403
    assert (await client.put("/v1/inventory/1", headers=bearer("analyst"), json={"warehouse_id": 1, "quantity": 5})).status_code == 403
    assert (await client.get("/v1/inventory", headers=bearer("catalog_manager"))).status_code == 200     # catalog_manager lit les stocks
    assert (await client.get("/v1/warehouses", headers=bearer("catalog_manager"))).status_code == 403
    assert (await client.get("/v1/warehouses", headers=bearer("logistics"))).status_code == 200
    assert (await client.get("/v1/warehouses", headers=bearer("analyst", ttl=-1))).status_code == 401       # jeton expiré


async def test_warehouse_stock_lists_products_biggest_first(client, bearer):
    rows = (await client.get("/v1/warehouses/1/stock", headers=bearer("service_account"))).json()
    assert len(rows) >= 12 and rows == sorted(rows, key=lambda r: (-r["quantity"], r["product_id"]))
    assert (await client.get("/v1/warehouses/999/stock", headers=bearer("admin"))).status_code == 404


async def test_warehouses_fill_rate_and_saturation_threshold(client, bearer):
    rows = (await client.get("/v1/warehouses", headers=bearer("admin"))).json()
    assert {w["id"] for w in rows} >= {1, 2, 3, 4}
    for w in rows:
        assert w["fill_rate_pct"] == round(100 * w["used_units"] / w["capacity_units"], 1)
        assert w["status"] == ("saturation_proche" if w["fill_rate_pct"] > 90 else "normal")
    p = random.randint(10**6, 10**7)
    await make_product(client, bearer, p, 5000, warehouse=4)           # pousse Marseille au-dessus de 90 %
    marseille = next(w for w in (await client.get("/v1/warehouses", headers=bearer("admin"))).json() if w["id"] == 4)
    assert marseille["status"] == "saturation_proche"
    await make_product(client, bearer, p, 0, warehouse=4)


async def test_delete_ordered_product_is_refused(client, bearer):
    p, order, h = random.randint(10**6, 10**7), oid(), bearer("service_account")
    await make_product(client, bearer, p, 3)
    await client.post("/v1/inventory/reservations", headers=h, json={"order_id": order, "lines": [{"product_id": p, "quantity": 1}]})
    r = await client.delete(f"/v1/inventory/{p}", headers=h)
    assert r.status_code == 409 and r.json()["code"] == "product_already_ordered"
    q = random.randint(10**6, 10**7)
    await make_product(client, bearer, q, 3)
    assert (await client.delete(f"/v1/inventory/{q}", headers=h)).status_code == 204
    assert (await client.get(f"/v1/inventory/{q}", headers=bearer("admin"))).status_code == 404


async def test_stock_events_are_written_to_outbox_and_relayed(client, bearer):
    p, order = random.randint(10**6, 10**7), oid()
    await make_product(client, bearer, p, 8)
    await client.post("/v1/inventory/reservations", headers=bearer("service_account"),
                      json={"order_id": order, "lines": [{"product_id": p, "quantity": 3}]})
    sender = FakeSender()
    relay = OutboxRelay(app.state.pool, "inventory", sender, "inventory-service")
    while await relay.relay_once():
        pass
    events = [json.loads(v) for _, _, v in sender.sent]
    mine = [e for e in events if e["payload"]["product_id"] == p]
    assert [e["payload"]["reason"] for e in mine] == ["adjusted", "reserved"]
    reserved = mine[1]
    assert reserved["event_type"] == "stock_changed" and reserved["payload"]["delta"] == -3 and reserved["payload"]["quantity_after"] == 5
    assert reserved["payload"]["warehouse_capacity"] > 0 and reserved["payload"]["order_id"] == order
    assert {t for t, _, _ in sender.sent} == {"market.stock"}
    assert await relay.relay_once() == 0               # rien à republier : published_at est renseigné
