"""Parcours complet de commande à travers 5 services : succès, refus de paiement + compensation, idempotence, pannes."""
import asyncio

import httpx
import pytest
from httpx import MockTransport

from market_common.resilience import CLOSED, OPEN
from orders_service.main import app as orders_app
from orders_service import repository as repo
from orders_service import service

pytestmark = pytest.mark.asyncio


async def test_paid_order_decrements_stock_and_emits_event(platform):
    pid = await platform.make_product(5000, 10)
    r = await platform.order([(pid, 2)])
    assert r.status_code == 201
    order = r.json()
    assert order["status"] == "paid" and order["total_cents"] == 10000 and order["lines"][0]["unit_price_cents"] == 5000
    assert order["ref"] == f"#{order['id']}" and order["customer_name"]
    assert await platform.stock(pid) == 8
    events = await platform.outbox("orders", order["id"])
    assert [e["payload"]["event_type"] for e in events] == ["order_paid"] and events[0]["topic"] == "market.orders"
    assert events[0]["payload"]["payload"]["total_cents"] == 10000
    stock_events = await platform.outbox("inventory", order["id"])
    assert [e["payload"]["payload"]["reason"] for e in stock_events] == ["reserved"]


async def test_payment_refused_triggers_saga_compensation(platform):
    pid = await platform.make_product(15000, 10)
    r = await platform.order([(pid, 2)])                         # 300 EUR > limite de 200 EUR
    assert r.status_code == 201
    order = r.json()
    assert order["status"] == "payment_failed" and order["failure_reason"] == "amount_exceeds_limit"
    assert await platform.stock(pid) == 10                       # <- le stock réservé a été rendu
    reasons = [e["payload"]["payload"]["reason"] for e in await platform.outbox("inventory", order["id"])]
    assert reasons == ["reserved", "released"]
    assert [e["payload"]["event_type"] for e in await platform.outbox("orders", order["id"])] == ["order_payment_failed"]


async def test_insufficient_stock_rejects_without_touching_other_lines(platform):
    a, b = await platform.make_product(1000, 5), await platform.make_product(1000, 1)
    r = await platform.order([(a, 2), (b, 3)])
    assert r.status_code == 409 and r.json()["code"] == "insufficient_stock" and r.json()["product_id"] == b
    assert await platform.stock(a) == 5 and await platform.stock(b) == 1
    got = await platform.orders.get(f"/v1/orders/{r.json()['order_id']}", headers=platform.bearer("analyst"))
    assert got.json()["status"] == "rejected" and got.json()["failure_reason"].startswith("insufficient_stock")


async def test_idempotency_key_reserves_stock_only_once(platform):
    pid = await platform.make_product(2000, 10)
    first = await platform.order([(pid, 3)], key="abc-123-" + str(pid))
    again = await platform.order([(pid, 3)], key="abc-123-" + str(pid))
    assert first.status_code == 201 and again.status_code == 200
    assert first.json()["id"] == again.json()["id"]
    assert await platform.stock(pid) == 7


async def test_concurrent_requests_with_same_key_create_one_order(platform):
    pid = await platform.make_product(2000, 10)
    results = await asyncio.gather(*[platform.order([(pid, 1)], key=f"race-{pid}") for _ in range(5)])
    assert {r.json()["id"] for r in results} and len({r.json()["id"] for r in results}) == 1
    assert await platform.stock(pid) == 9


async def test_unknown_or_archived_product_and_unknown_customer(platform):
    pid = await platform.make_product(2000, 10)
    from catalog_service.main import app as catalog_app
    catalog_app.state.repo.update(pid, {"status": "inactive"})
    r = await platform.order([(pid, 1)])
    assert r.status_code == 422 and r.json()["code"] == "product_unavailable"
    ok = await platform.make_product(2000, 10)
    assert (await platform.order([(ok, 1)], customer_id=999999)).status_code == 404


async def test_rbac_on_orders(platform):
    pid = await platform.make_product(2000, 10)
    body = {"customer_id": 1, "lines": [{"product_id": pid, "quantity": 1}]}
    assert (await platform.orders.post("/v1/orders", json=body)).status_code == 401
    assert (await platform.orders.post("/v1/orders", json=body, headers=platform.bearer("service_account", ttl=-5))).status_code == 401
    assert (await platform.orders.post("/v1/orders", json=body, headers=platform.bearer("analyst"))).status_code == 403
    assert (await platform.orders.post("/v1/orders", json=body, headers=platform.bearer("logistics"))).status_code == 403
    assert (await platform.orders.get("/v1/orders", headers=platform.bearer("analyst"))).status_code == 200
    assert (await platform.orders.get("/v1/orders", headers=platform.bearer("catalog_manager"))).status_code == 403
    assert (await platform.order([(pid, 1)], role="admin")).status_code == 201


async def test_validation_errors_are_homogeneous(platform):
    r = await platform.orders.post("/v1/orders", headers=platform.bearer("admin"), json={"customer_id": 1, "lines": []})
    assert r.status_code == 422 and r.json()["code"] == "validation_error"


async def test_payment_outage_compensates_then_circuit_breaker_opens_and_recovers(platform):
    import time
    from payments_service.main import CHAOS, CHAOS_UNTIL
    pid = await platform.make_product(2000, 100)
    CHAOS_UNTIL["t"] = time.monotonic() + 60                     # la panne simulée dure assez longtemps pour le test
    CHAOS.update(error_rate=1.0)                                  # le service Paiement renvoie 503
    breaker = orders_app.state.clients["payments"].breaker
    assert breaker.state == CLOSED
    for _ in range(5):
        r = await platform.order([(pid, 1)])
        assert r.status_code == 503 and r.json()["code"] == "payment_unavailable"
    assert breaker.state == OPEN                                  # 5 échecs consécutifs : le circuit s'ouvre
    assert await platform.stock(pid) == 100                       # chaque commande a rendu son stock (compensation)
    r = await platform.order([(pid, 1)])                          # circuit ouvert : échec immédiat, sans appeler Paiement
    assert r.status_code == 503 and "circuit ouvert" in r.json()["message"]
    CHAOS.update(error_rate=0.0)
    breaker.recovery_timeout = 0.1
    await asyncio.sleep(0.2)                                      # semi-ouvert : une requête d'essai est autorisée
    ok = await platform.order([(pid, 1)])
    assert ok.status_code == 201 and ok.json()["status"] == "paid" and breaker.state == CLOSED


async def test_inventory_outage_opens_breaker_and_orders_fail_fast(platform):
    pid = await platform.make_product(2000, 100)
    def down(request):
        raise httpx.ConnectError("connection refused")
    clients = orders_app.state.clients
    original = clients["inventory"]._client
    clients["inventory"]._client = httpx.AsyncClient(base_url="http://inventory", transport=MockTransport(down))
    try:
        for _ in range(5):
            r = await platform.order([(pid, 1)])
            assert r.status_code == 503 and r.json()["code"] == "inventory_unavailable"
        assert clients["inventory"].breaker.state == OPEN
        got = await platform.orders.get("/v1/orders?limit=1&status=rejected", headers=platform.bearer("admin"))
        assert got.json()[0]["failure_reason"] == "inventory_unavailable"
    finally:
        clients["inventory"]._client = original
        clients["inventory"].breaker.success()


async def test_stuck_pending_order_is_recovered(platform):
    pid = await platform.make_product(2000, 10)
    cust = 1
    async with orders_app.state.pool.connection() as conn:       # commande « pending » vieille de 5 minutes (le service a planté)
        cur = await conn.execute("INSERT INTO orders.orders (customer_id, status, total_cents, created_at, updated_at) "
                                 "VALUES (%s, 'pending', 4000, now() - interval '5 minutes', now() - interval '5 minutes') RETURNING id, created_at", (cust,))
        row = await cur.fetchone()
        order_id = row["id"]
        await conn.execute("INSERT INTO orders.order_lines (order_id, order_created_at, line_no, product_id, quantity, unit_price_cents) VALUES (%s, %s, 1, %s, 2, 2000)",
                           (order_id, row["created_at"], pid))
    r = await platform.inventory.post("/v1/inventory/reservations", headers=platform.bearer("service_account"),
                                      json={"order_id": order_id, "lines": [{"product_id": pid, "quantity": 2}]})
    assert r.status_code == 201 and await platform.stock(pid) == 8
    assert await service.recover_stuck_orders(orders_app, older_than_s=60) >= 1     # le service avait « planté » après la réservation
    assert await platform.stock(pid) == 10
    got = await platform.orders.get(f"/v1/orders/{order_id}", headers=platform.bearer("admin"))
    assert got.json()["status"] == "rejected" and got.json()["failure_reason"] == "recovered_after_timeout"


async def test_fulfilment_progresses_paid_orders_and_emits_delivery_events(platform):
    pid = await platform.make_product(2000, 10)
    order = (await platform.order([(pid, 1)])).json()
    async with orders_app.state.pool.connection() as conn:
        await conn.execute("UPDATE orders.orders SET updated_at = now() - interval '1 minute' WHERE id = %s", (order["id"],))
        assert await repo.advance_fulfilment(conn, "paid", "preparing", 20) >= 1
    got = await platform.orders.get(f"/v1/orders/{order['id']}", headers=platform.bearer("admin"))
    assert got.json()["status"] == "preparing"
    topics = [e["topic"] for e in await platform.outbox("orders", order["id"])]
    assert topics == ["market.orders", "market.deliveries"]


async def test_order_list_shape_matches_dashboard_needs(platform):
    pid = await platform.make_product(3000, 10)
    await platform.order([(pid, 1)])
    rows = (await platform.orders.get("/v1/orders?limit=5", headers=platform.bearer("analyst"))).json()
    assert rows and set(rows[0]) >= {"id", "ref", "customer_name", "total_cents", "status", "created_at"}
    assert rows == sorted(rows, key=lambda r: r["created_at"], reverse=True)


async def test_customer_role_orders_only_for_own_account(platform):
    pid = await platform.make_product(2000, 5)
    r = await platform.order([(pid, 1)], customer_id=99, role="customer")     # le client ne peut pas choisir un autre compte
    assert r.status_code == 201 and r.json()["customer_id"] == 1
    mine = await platform.orders.get("/v1/orders?customer_id=99", headers=platform.bearer("customer"))
    assert mine.status_code == 200 and {o["customer_id"] for o in mine.json()} <= {1}
    assert (await platform.orders.get(f"/v1/orders/{r.json()['id']}", headers=platform.bearer("customer"))).status_code == 403


async def test_customer_sees_only_recent_orders_by_default(platform):
    async with orders_app.state.pool.connection() as conn:       # une commande vieille de 60 jours (client 1) : hors des 30 jours par défaut
        await conn.execute("INSERT INTO orders.orders (customer_id, status, total_cents, created_at, updated_at) "
                           "VALUES (1, 'delivered', 1234, now() - interval '60 days', now() - interval '60 days')")
    pid = await platform.make_product(1000, 5)
    new_id = (await platform.order([(pid, 1)])).json()["id"]
    recent = (await platform.orders.get("/v1/orders?limit=200", headers=platform.bearer("customer"))).json()
    assert new_id in [o["id"] for o in recent]
    assert all(o["total_cents"] != 1234 for o in recent)          # la vieille commande est masquée
    older = (await platform.orders.get("/v1/orders?limit=200&days=90", headers=platform.bearer("customer"))).json()
    assert any(o["total_cents"] == 1234 for o in older)           # visible si on élargit la fenêtre
